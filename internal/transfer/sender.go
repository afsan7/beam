package transfer

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"time"

	"github.com/afsan7/beam/internal/protocol"
	"github.com/pion/webrtc/v4"
)

// Back-pressure marks for each lane's send buffer.
const (
	laneHighWater = 4 << 20
	laneLowWater  = 1 << 20
)

// DefaultLanes is the default number of files sent concurrently.
const DefaultLanes = 4

// SenderOptions configure a Sender.
type SenderOptions struct {
	Options
	// Lanes is the number of files streamed concurrently, between 1 and
	// protocol.MaxLanes. Zero means DefaultLanes.
	Lanes int
}

// Sender offers a Plan to one receiver.
type Sender struct {
	plan Plan
	opts SenderOptions
}

// NewSender returns a sender for plan.
func NewSender(plan Plan, opts SenderOptions) *Sender {
	return &Sender{plan: plan, opts: opts}
}

type lane struct {
	dc  *webrtc.DataChannel
	low chan struct{}
}

type senderRun struct {
	*session
	plan  Plan
	lanes []*lane
	start time.Time

	ackMu sync.Mutex
	sent  map[int]bool // file id -> fully streamed
	acked map[int]bool
}

// Run performs the transfer. It returns nil only after the receiver has
// confirmed every file is saved and verified.
func (snd *Sender) Run(ctx context.Context) (Result, error) {
	s, err := newSession(ctx, snd.opts.Options)
	if err != nil {
		return Result{}, err
	}
	r := &senderRun{session: s, plan: snd.plan, sent: map[int]bool{}, acked: map[int]bool{}}

	var workers sync.WaitGroup
	if err := r.setup(snd.laneCount(), &workers); err != nil {
		s.finish(err)
	}
	<-s.done
	s.close()
	workers.Wait()

	if s.err != nil {
		return Result{}, s.err
	}
	return Result{
		Files:    snd.plan.Manifest.Files(),
		Bytes:    snd.plan.Manifest.Total,
		Duration: time.Since(r.start),
	}, nil
}

func (snd *Sender) laneCount() int {
	n := snd.opts.Lanes
	if n <= 0 {
		n = DefaultLanes
	}
	n = min(n, protocol.MaxLanes, snd.plan.Manifest.Files())
	return n
}

func (r *senderRun) setup(lanes int, workers *sync.WaitGroup) error {
	control, err := r.pc.CreateDataChannel(protocol.ControlLabel, nil)
	if err != nil {
		return fmt.Errorf("creating control channel: %w", err)
	}
	r.attachControl(control)

	for i := range lanes {
		dc, err := r.pc.CreateDataChannel(protocol.LaneLabel(i), nil)
		if err != nil {
			return fmt.Errorf("creating lane %d: %w", i, err)
		}
		l := &lane{dc: dc, low: make(chan struct{}, 1)}
		dc.SetBufferedAmountLowThreshold(laneLowWater)
		dc.OnBufferedAmountLow(func() {
			select {
			case l.low <- struct{}{}:
			default:
			}
		})
		dc.OnClose(func() { r.peerGone(ErrPeerClosed) })
		r.lanes = append(r.lanes, l)
	}

	r.rep.Status("Preparing connection")
	offer, err := r.pc.CreateOffer(nil)
	if err != nil {
		return fmt.Errorf("creating offer: %w", err)
	}
	if err := r.gather(offer); err != nil {
		return err
	}
	if err := r.opts.Signaler.Send(r.ctx, *r.pc.LocalDescription()); err != nil {
		return err
	}
	answer, err := r.opts.Signaler.Receive(r.ctx)
	if err != nil {
		return err
	}
	r.rep.Status("Connecting")
	if err := r.pc.SetRemoteDescription(answer); err != nil {
		return fmt.Errorf("applying the receiver's reply: %w", err)
	}
	if err := r.waitConnected(false); err != nil {
		return err
	}

	workers.Add(1)
	go func() {
		defer workers.Done()
		if err := r.drive(workers); err != nil && !errors.Is(err, errFinished) {
			r.finish(err)
		}
	}()
	return nil
}

func (r *senderRun) drive(workers *sync.WaitGroup) error {
	if err := r.hello(true); err != nil {
		return err
	}
	pages, err := protocol.ManifestPages(r.plan.Manifest)
	if err != nil {
		return err
	}
	for _, p := range pages {
		if err := r.sendControl(p); err != nil {
			return err
		}
	}

	r.rep.Status("Waiting for the receiver to accept")
	m, err := r.expect(protocol.TypeAccept, protocol.TypeReject)
	if err != nil {
		return err
	}
	if m.T == protocol.TypeReject {
		if m.Reason != "" {
			return fmt.Errorf("%w by the receiver: %s", ErrRejected, m.Reason)
		}
		return fmt.Errorf("%w by the receiver", ErrRejected)
	}

	r.start = time.Now()
	r.rep.Start(r.plan.Manifest)
	r.touch()
	r.transferring.Store(true)

	jobs := make(chan int)
	for _, l := range r.lanes {
		workers.Add(1)
		go func() {
			defer workers.Done()
			buf := make([]byte, protocol.ChunkSize)
			for id := range jobs {
				if err := r.sendFile(l, id, buf); err != nil {
					if !errors.Is(err, errFinished) {
						r.finish(err)
					}
					return
				}
			}
		}()
	}
	workers.Add(1)
	go func() {
		defer workers.Done()
		defer close(jobs)
		for _, e := range r.plan.Manifest.Entries {
			if e.Dir {
				continue
			}
			select {
			case jobs <- e.ID:
			case <-r.done:
				return
			}
		}
	}()

	for remaining := r.plan.Manifest.Files(); remaining > 0; remaining-- {
		m, err := r.expect(protocol.TypeAck)
		if err != nil {
			return err
		}
		if err := r.recordAck(m.ID); err != nil {
			return err
		}
	}

	r.complete.Store(true)
	r.transferring.Store(false)
	_ = r.sendControl(protocol.Message{T: protocol.TypeDone}) // flushed by close
	r.finish(nil)
	return nil
}

func (r *senderRun) recordAck(id int) error {
	entries := r.plan.Manifest.Entries
	r.ackMu.Lock()
	valid := id >= 0 && id < len(entries) && !entries[id].Dir && r.sent[id] && !r.acked[id]
	if valid {
		r.acked[id] = true
	}
	r.ackMu.Unlock()
	if !valid {
		return fmt.Errorf("%w: unexpected acknowledgment for entry %d", protocol.ErrProtocol, id)
	}
	r.rep.FileDone(entries[id], entries[id].Path)
	return nil
}

// sendFile streams one file on l: begin, its bytes in chunks with
// back-pressure, then end with its SHA-256. The source must still match the
// size and modification time recorded in the manifest.
func (r *senderRun) sendFile(l *lane, id int, buf []byte) error {
	e := r.plan.Manifest.Entries[id]
	f, err := os.Open(r.plan.Paths[id])
	if err != nil {
		return fmt.Errorf("opening %s: %w", r.plan.Paths[id], err)
	}
	defer f.Close()
	if err := checkUnchanged(f, e); err != nil {
		return err
	}

	if err := sendMessage(l.dc, protocol.Message{T: protocol.TypeBegin, ID: id}); err != nil {
		return err
	}
	r.rep.FileStart(e)

	h := sha256.New()
	for remaining := e.Size; remaining > 0; {
		n := int(min(int64(len(buf)), remaining))
		if _, err := io.ReadFull(f, buf[:n]); err != nil {
			if errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF) {
				return fmt.Errorf("%w: %s got shorter while being sent", errSourceChanged, r.plan.Paths[id])
			}
			return fmt.Errorf("reading %s: %w", r.plan.Paths[id], err)
		}
		h.Write(buf[:n])
		if err := l.dc.Send(buf[:n]); err != nil {
			if r.finished() {
				return errFinished
			}
			return fmt.Errorf("sending %s: %w", e.Path, err)
		}
		remaining -= int64(n)
		r.touch()
		r.rep.Progress(int64(n))
		if err := r.waitBuffer(l); err != nil {
			return err
		}
	}
	if err := checkUnchanged(f, e); err != nil {
		return err
	}
	if n, _ := f.Read(buf[:1]); n > 0 {
		return fmt.Errorf("%w: %s grew while being sent", errSourceChanged, r.plan.Paths[id])
	}

	r.ackMu.Lock()
	r.sent[id] = true
	r.ackMu.Unlock()
	return sendMessage(l.dc, protocol.Message{T: protocol.TypeEnd, ID: id, SHA256: hex.EncodeToString(h.Sum(nil))})
}

// waitBuffer blocks while the lane's send buffer is above the high-water mark.
// A buffer that is still draining counts as activity for the idle watchdog,
// since on a slow link draining to the low-water mark can take a while.
func (r *senderRun) waitBuffer(l *lane) error {
	last := l.dc.BufferedAmount()
	if last <= laneHighWater {
		return nil
	}
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for {
		select {
		case <-l.low:
		case <-tick.C:
		case <-r.done:
			return errFinished
		}
		amount := l.dc.BufferedAmount()
		if amount <= laneHighWater {
			return nil
		}
		if amount < last {
			r.touch()
		}
		last = amount
	}
}

func checkUnchanged(f *os.File, e protocol.Entry) error {
	info, err := f.Stat()
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || info.Size() != e.Size || info.ModTime().UnixNano() != e.MTime {
		return fmt.Errorf("%w: %s was modified after the transfer started", errSourceChanged, f.Name())
	}
	return nil
}
