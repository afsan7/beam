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
	"sync/atomic"
	"time"

	"github.com/afsan7/beam/internal/protocol"
	"github.com/pion/webrtc/v4"
)

// Back-pressure marks for each lane's send buffer.
const (
	laneHighWater = 4 << 20
	laneLowWater  = 1 << 20
)

// DefaultLanes is the default number of parallel lanes (and connections).
const DefaultLanes = 4

// SenderOptions configure a Sender.
type SenderOptions struct {
	Options
	// Lanes is the number of parallel lanes, each on its own peer connection,
	// between 1 and protocol.MaxLanes. Zero means DefaultLanes. Fewer are used
	// when there are fewer segments to send.
	Lanes int
}

// Sender offers a Plan to one receiver.
type Sender struct {
	plan Plan
	opts SenderOptions

	// extrasUsed counts extra connections that carried data, and sentBytes
	// the file bytes put on the wire (tests only).
	extrasUsed atomic.Int32
	sentBytes  atomic.Int64
}

// NewSender returns a sender for plan.
func NewSender(plan Plan, opts SenderOptions) *Sender {
	return &Sender{plan: plan, opts: opts}
}

type lane struct {
	index int
	dc    *webrtc.DataChannel
	low   chan struct{}
}

// job is one file segment to send.
type job struct {
	id     int
	offset int64
}

type senderRun struct {
	*session
	sender *Sender
	plan   Plan
	lanes  int
	jobs   chan job
	start  time.Time

	// workers tracks every goroutine Run must wait for; spawn refuses new
	// ones once Run has begun waiting.
	workerMu sync.Mutex
	stopping bool
	workers  sync.WaitGroup

	answers map[int]chan string // extra connection -> its answer
	// candidates carries each extra connection's trickled candidates from
	// drive to openConnection; answered, candidatesDone and candidateMsgs,
	// used only by drive, enforce that they follow the answer, end with
	// Last, and stay within protocol.MaxCandidateMessages.
	candidates     map[int]chan protocol.Message
	answered       map[int]bool
	candidatesDone map[int]bool
	candidateMsgs  map[int]int

	ackMu       sync.Mutex
	sentSegs    map[int]int // file id -> segments fully sent
	acked       map[int]bool
	fileStarted map[int]bool

	// skip lists, per file, segments the receiver already has (resuming).
	// Written before the workers start, read-only afterwards.
	skip         map[int]map[int64]bool
	resumedBytes int64
}

// Run performs the transfer. It returns nil only after the receiver has
// confirmed every file is saved and verified.
func (snd *Sender) Run(ctx context.Context) (Result, error) {
	s, err := newSession(ctx, snd.opts.Options)
	if err != nil {
		return Result{}, err
	}
	r := &senderRun{
		session: s,
		sender:  snd,
		plan:    snd.plan,
		lanes:   snd.laneCount(),
		jobs:    make(chan job),
		answers: map[int]chan string{},

		candidates:     map[int]chan protocol.Message{},
		answered:       map[int]bool{},
		candidatesDone: map[int]bool{},
		candidateMsgs:  map[int]int{},
		sentSegs:       map[int]int{},
		acked:          map[int]bool{},

		fileStarted: map[int]bool{},
	}
	for c := 1; c < r.lanes; c++ {
		r.answers[c] = make(chan string, 1)
		r.candidates[c] = make(chan protocol.Message, protocol.MaxCandidateMessages)
	}

	if err := r.setup(); err != nil {
		s.finish(err)
	}
	<-s.done
	s.close()
	r.workerMu.Lock()
	r.stopping = true
	r.workerMu.Unlock()
	r.workers.Wait()

	if s.err != nil {
		return Result{}, s.err
	}
	return Result{
		Files:    snd.plan.Manifest.Files(),
		Bytes:    snd.plan.Manifest.Total,
		Resumed:  r.resumedBytes,
		Duration: time.Since(r.start),
	}, nil
}

// laneCount is the requested number of lanes, limited to the number of
// segments to send.
func (snd *Sender) laneCount() int {
	n := snd.opts.Lanes
	if n <= 0 {
		n = DefaultLanes
	}
	segments := 0
	for _, e := range snd.plan.Manifest.Entries {
		if !e.Dir {
			segments += protocol.Segments(e.Size)
		}
		if segments >= protocol.MaxLanes {
			break
		}
	}
	return max(1, min(n, protocol.MaxLanes, segments))
}

// spawn runs fn in a tracked goroutine unless Run is already shutting down.
func (r *senderRun) spawn(fn func()) {
	r.workerMu.Lock()
	defer r.workerMu.Unlock()
	if r.stopping {
		return
	}
	r.workers.Add(1)
	go func() {
		defer r.workers.Done()
		fn()
	}()
}

// newLane creates lane index on pc. The caller installs its OnOpen handler.
func (r *senderRun) newLane(pc *webrtc.PeerConnection, index int) (*lane, error) {
	dc, err := pc.CreateDataChannel(protocol.LaneLabel(index), nil)
	if err != nil {
		return nil, fmt.Errorf("creating lane %d: %w", index, err)
	}
	l := &lane{index: index, dc: dc, low: make(chan struct{}, 1)}
	dc.SetBufferedAmountLowThreshold(laneLowWater)
	dc.OnBufferedAmountLow(func() {
		select {
		case l.low <- struct{}{}:
		default:
		}
	})
	return l, nil
}

func (r *senderRun) setup() error {
	control, err := r.pc.CreateDataChannel(protocol.ControlLabel, nil)
	if err != nil {
		return fmt.Errorf("creating control channel: %w", err)
	}
	r.attachControl(control)
	accepted := make(chan struct{})
	l0, err := r.newLane(r.pc, 0)
	if err != nil {
		return err
	}
	primary := r.peers[0]
	l0.dc.OnOpen(func() {
		r.spawn(func() {
			select {
			case <-accepted:
				r.work(l0, primary)
			case <-r.done:
			}
		})
	})
	l0.dc.OnClose(func() { r.peerGone(ErrPeerClosed) })

	r.rep.Status("Preparing connection")
	offer, err := r.pc.CreateOffer(nil)
	if err != nil {
		return fmt.Errorf("creating offer: %w", err)
	}
	t, trickle := r.opts.Signaler.(Trickler)
	offer, forward, err := r.describe(r.pc, offer, trickle, func(c []string, last bool) error {
		return t.SendCandidates(r.ctx, c, last)
	})
	if err != nil {
		return err
	}
	if err := r.opts.Signaler.Send(r.ctx, offer); err != nil {
		return err
	}
	r.spawn(forward)
	answer, err := r.opts.Signaler.Receive(r.ctx)
	if err != nil {
		return err
	}
	r.rep.Status("Connecting")
	if err := r.pc.SetRemoteDescription(answer); err != nil {
		return fmt.Errorf("applying the receiver's reply: %w", err)
	}
	if trickle {
		r.spawn(func() { r.receiveCandidates(t, r.pc) })
	}
	if err := r.waitConnected(false); err != nil {
		return err
	}

	r.spawn(func() {
		if err := r.drive(accepted); err != nil && !errors.Is(err, errFinished) {
			r.finish(err)
		}
	})
	return nil
}

func (r *senderRun) drive(accepted chan struct{}) error {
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
	var offers []protocol.ResumeOffer
	var m protocol.Message
	maxSegs := r.maxOfferItems()
	offerPages, offerSegs := 0, 0
	for {
		var err error
		m, err = r.expect(protocol.TypeAccept, protocol.TypeReject, protocol.TypeResume)
		if err != nil {
			return err
		}
		if m.T != protocol.TypeResume {
			break
		}
		// Bound everything a receiver can make us buffer: pages (even
		// empty ones), items, and segment hashes.
		offerPages++
		offers = append(offers, m.Offers...)
		for _, o := range m.Offers {
			offerSegs += len(o.Segments)
		}
		if offerPages > maxSegs || len(offers) > maxSegs || offerSegs > maxSegs {
			return fmt.Errorf("%w: too many resume offers", protocol.ErrProtocol)
		}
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
	remaining := r.plan.Manifest.Files()
	if len(offers) > 0 {
		done, err := r.resume(offers)
		if err != nil {
			return err
		}
		remaining -= done
	}
	r.spawn(r.feed)
	close(accepted)
	for c := 1; c < r.lanes; c++ {
		r.spawn(func() { r.openConnection(c) })
	}

	for remaining > 0 {
		m, err := r.expect(protocol.TypeAck, protocol.TypePeerAnswer, protocol.TypePeerCandidates)
		if err != nil {
			return err
		}
		if m.T == protocol.TypePeerAnswer {
			if err := r.deliverAnswer(m); err != nil {
				return err
			}
			continue
		}
		if m.T == protocol.TypePeerCandidates {
			if err := r.deliverCandidates(m); err != nil {
				return err
			}
			continue
		}
		if err := r.recordAck(m.ID); err != nil {
			return err
		}
		remaining--
	}

	r.complete.Store(true)
	r.transferring.Store(false)
	_ = r.sendControl(protocol.Message{T: protocol.TypeDone}) // flushed by close
	r.finish(nil)
	return nil
}

// feed queues every file segment in manifest order.
func (r *senderRun) feed() {
	defer close(r.jobs)
	for _, e := range r.plan.Manifest.Entries {
		if e.Dir {
			continue
		}
		for i := range protocol.Segments(e.Size) {
			offset := int64(i) * protocol.SegmentSize
			if r.skip[e.ID][offset] {
				continue // the receiver already has it
			}
			select {
			case r.jobs <- job{id: e.ID, offset: offset}:
			case <-r.done:
				return
			}
		}
	}
}

// work sends queued segments on l, which travels on p, until the queue is
// empty.
func (r *senderRun) work(l *lane, p *peer) {
	buf := make([]byte, protocol.ChunkSize)
	first := true
	for j := range r.jobs {
		if first && p.index > 0 {
			r.sender.extrasUsed.Add(1)
		}
		first = false
		if err := r.sendSegment(l, j, buf); err != nil {
			if !errors.Is(err, errFinished) {
				r.finish(err)
			}
			return
		}
	}
}

// openConnection negotiates extra connection c, which carries lane c. It runs
// after acceptance. The offer can queue behind file data on the primary
// connection, so there is no deadline for the receiver's answer; once it has
// arrived, a connection whose lane does not open within ConnectTimeout is
// abandoned and the other lanes carry its share. Once its lane is open it is
// required like the primary connection (see peer).
func (r *senderRun) openConnection(c int) {
	pc, err := r.opts.NewPeer()
	if err != nil {
		return
	}
	p := r.addPeer(pc, c)
	l, err := r.newLane(pc, c)
	if err != nil {
		p.abandon()
		return
	}
	opened := make(chan struct{})
	l.dc.OnOpen(func() {
		close(opened)
		if p.markOpened() {
			r.spawn(func() { r.work(l, p) })
		}
	})
	l.dc.OnClose(func() {
		if p.required() {
			r.peerGone(ErrPeerClosed)
		}
	})

	// Candidates trickle over the control channel after the offer.
	offer, err := pc.CreateOffer(nil)
	var forward func()
	if err == nil {
		offer, forward, err = r.describe(pc, offer, true, func(cands []string, last bool) error {
			return r.sendControl(protocol.Message{T: protocol.TypePeerCandidates, Conn: c, Candidates: cands, Last: last})
		})
	}
	if err == nil {
		err = r.sendControl(protocol.Message{T: protocol.TypePeerOffer, Conn: c, SDP: offer.SDP})
	}
	if err != nil {
		p.abandon()
		return
	}
	r.spawn(forward)
	select {
	case sdp := <-r.answers[c]:
		if err := pc.SetRemoteDescription(webrtc.SessionDescription{Type: webrtc.SDPTypeAnswer, SDP: sdp}); err != nil {
			p.abandon()
			return
		}
	case <-r.done:
		return
	}
	timer := time.NewTimer(r.opts.ConnectTimeout)
	defer timer.Stop()
	for {
		select {
		case m := <-r.candidates[c]:
			addCandidates(pc, m.Candidates)
			continue
		case <-opened:
		case <-timer.C:
			p.abandon()
		case <-r.done:
		}
		return
	}
}

func (r *senderRun) deliverAnswer(m protocol.Message) error {
	ch, ok := r.answers[m.Conn]
	if !ok {
		return fmt.Errorf("%w: answer for unknown connection %d", protocol.ErrProtocol, m.Conn)
	}
	select {
	case ch <- m.SDP:
		r.answered[m.Conn] = true
		return nil
	default:
		return fmt.Errorf("%w: repeated answer for connection %d", protocol.ErrProtocol, m.Conn)
	}
}

// deliverCandidates passes the receiver's trickled candidates for an extra
// connection to openConnection. They must follow its answer, end with one
// marked Last, and stay within protocol.MaxCandidateMessages.
func (r *senderRun) deliverCandidates(m protocol.Message) error {
	ch, ok := r.candidates[m.Conn]
	if !ok || !r.answered[m.Conn] || r.candidatesDone[m.Conn] {
		return fmt.Errorf("%w: unexpected candidates for connection %d", protocol.ErrProtocol, m.Conn)
	}
	if r.candidateMsgs[m.Conn]++; r.candidateMsgs[m.Conn] > protocol.MaxCandidateMessages {
		return fmt.Errorf("%w: too many candidate messages for connection %d", protocol.ErrProtocol, m.Conn)
	}
	r.candidatesDone[m.Conn] = m.Last
	ch <- m // buffered for MaxCandidateMessages
	return nil
}

func (r *senderRun) recordAck(id int) error {
	entries := r.plan.Manifest.Entries
	r.ackMu.Lock()
	valid := id >= 0 && id < len(entries) && !entries[id].Dir &&
		r.sentSegs[id] == protocol.Segments(entries[id].Size)-len(r.skip[id]) && !r.acked[id]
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

// sendSegment streams one segment on l: begin, its bytes in chunks with
// back-pressure, then end with the segment's SHA-256. The source must still
// match the size and modification time recorded in the manifest.
func (r *senderRun) sendSegment(l *lane, j job, buf []byte) error {
	e := r.plan.Manifest.Entries[j.id]
	path := r.plan.Paths[j.id]
	f, err := openSource(path)
	if err != nil {
		return fmt.Errorf("opening %s: %w", path, err)
	}
	defer f.Close()
	if err := checkUnchanged(f, e); err != nil {
		return err
	}
	if j.id < len(r.plan.infos) {
		if info, err := f.Stat(); err != nil || !os.SameFile(info, r.plan.infos[j.id]) {
			return fmt.Errorf("%w: %s was replaced after the transfer started", errSourceChanged, path)
		}
	}

	if err := sendMessage(l.dc, protocol.Message{T: protocol.TypeBegin, ID: j.id, Offset: j.offset}); err != nil {
		return r.sendErr(err)
	}
	r.ackMu.Lock()
	first := !r.fileStarted[j.id]
	r.fileStarted[j.id] = true
	r.ackMu.Unlock()
	if first {
		r.rep.FileStart(e)
	}

	length := protocol.SegmentLen(e.Size, j.offset)
	src := io.NewSectionReader(f, j.offset, length)
	h := sha256.New()
	for remaining := length; remaining > 0; {
		n := int(min(int64(len(buf)), remaining))
		if _, err := io.ReadFull(src, buf[:n]); err != nil {
			if errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF) {
				return fmt.Errorf("%w: %s got shorter while being sent", errSourceChanged, path)
			}
			return fmt.Errorf("reading %s: %w", path, err)
		}
		h.Write(buf[:n])
		if err := l.dc.Send(buf[:n]); err != nil {
			return r.sendErr(fmt.Errorf("sending %s: %w", e.Path, err))
		}
		remaining -= int64(n)
		r.sender.sentBytes.Add(int64(n))
		r.touch()
		r.rep.Progress(int64(n))
		if err := r.waitBuffer(l); err != nil {
			return err
		}
	}
	if err := checkUnchanged(f, e); err != nil {
		return err
	}
	if j.offset+length == e.Size {
		if n, _ := f.ReadAt(buf[:1], e.Size); n > 0 {
			return fmt.Errorf("%w: %s grew while being sent", errSourceChanged, path)
		}
	}

	r.ackMu.Lock()
	r.sentSegs[j.id]++
	r.ackMu.Unlock()
	end := protocol.Message{T: protocol.TypeEnd, ID: j.id, Offset: j.offset, SHA256: hex.EncodeToString(h.Sum(nil))}
	if err := sendMessage(l.dc, end); err != nil {
		return r.sendErr(err)
	}
	return nil
}

// sendErr reports a send failure, or errFinished if the session already
// ended (the channel was closed underneath the send).
func (r *senderRun) sendErr(err error) error {
	if r.finished() {
		return errFinished
	}
	return err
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
