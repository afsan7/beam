package transfer

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/afsan7/beam/internal/protocol"
	"github.com/pion/webrtc/v4"
)

// ReceiverOptions configure a Receiver.
type ReceiverOptions struct {
	Options
	// Dir is the output directory. It is created if missing.
	Dir string
	// Confirm decides whether to accept the offered manifest. Required.
	Confirm func(ctx context.Context, m protocol.Manifest) (bool, error)
}

// Receiver accepts one transfer into a directory.
type Receiver struct {
	opts ReceiverOptions
}

// NewReceiver returns a receiver.
func NewReceiver(opts ReceiverOptions) *Receiver {
	return &Receiver{opts: opts}
}

type receiverRun struct {
	*session
	store   *Store
	confirm func(context.Context, protocol.Manifest) (bool, error)
	start   time.Time

	stateMu   sync.Mutex
	manifest  protocol.Manifest
	accepted  bool
	lanes     map[int]bool
	started   map[int]bool
	saved     []string
	committed int
	files     int
	// fileCount is the number of file entries in the accepted manifest.
	fileCount int

	completed chan struct{}
}

// Run receives one transfer. It returns nil once every offered file has been
// verified and saved, ErrRejected if the transfer is declined, and otherwise
// the first error that ended the session. Incomplete files are removed.
func (rcv *Receiver) Run(ctx context.Context) (Result, error) {
	if rcv.opts.Confirm == nil {
		return Result{}, errors.New("transfer: Confirm is required")
	}
	store := NewStore(rcv.opts.Dir)
	s, err := newSession(ctx, rcv.opts.Options)
	if err != nil {
		_ = store.Close()
		return Result{}, err
	}
	r := &receiverRun{
		session:   s,
		store:     store,
		confirm:   rcv.opts.Confirm,
		lanes:     map[int]bool{},
		started:   map[int]bool{},
		completed: make(chan struct{}),
	}

	var driver sync.WaitGroup
	if err := r.setup(&driver); err != nil {
		s.finish(err)
	}
	<-s.done
	s.close()
	driver.Wait()
	_ = store.Close()

	if s.err != nil {
		return Result{}, s.err
	}
	r.stateMu.Lock()
	defer r.stateMu.Unlock()
	return Result{
		Files:    r.files,
		Bytes:    r.manifest.Total,
		Duration: time.Since(r.start),
		Saved:    append([]string(nil), r.saved...),
	}, nil
}

func (r *receiverRun) setup(driver *sync.WaitGroup) error {
	r.pc.OnDataChannel(r.onDataChannel)

	offer, err := r.opts.Signaler.Receive(r.ctx)
	if err != nil {
		return err
	}
	if err := r.pc.SetRemoteDescription(offer); err != nil {
		return fmt.Errorf("applying the sender's offer: %w", err)
	}
	r.rep.Status("Preparing connection")
	answer, err := r.pc.CreateAnswer(nil)
	if err != nil {
		return fmt.Errorf("creating reply: %w", err)
	}
	if err := r.gather(answer); err != nil {
		return err
	}
	if err := r.opts.Signaler.Send(r.ctx, *r.pc.LocalDescription()); err != nil {
		return err
	}
	r.rep.Status("Connecting")
	if err := r.waitConnected(true); err != nil {
		return err
	}

	driver.Add(1)
	go func() {
		defer driver.Done()
		if err := r.drive(); err != nil && !errors.Is(err, errFinished) {
			r.finish(err)
		}
	}()
	return nil
}

func (r *receiverRun) onDataChannel(dc *webrtc.DataChannel) {
	if dc.Label() == protocol.ControlLabel {
		r.session.mu.Lock()
		dup := r.control != nil
		r.session.mu.Unlock()
		if dup {
			r.finish(fmt.Errorf("%w: second control channel", protocol.ErrProtocol))
			return
		}
		r.attachControl(dc)
		// Channels announced by the peer may already be open.
		if dc.ReadyState() == webrtc.DataChannelStateOpen {
			r.openOnce.Do(func() { close(r.controlOpen) })
		}
		return
	}
	index, err := protocol.ParseLaneLabel(dc.Label())
	if err != nil {
		r.finish(err)
		return
	}
	r.stateMu.Lock()
	dup := r.lanes[index]
	r.lanes[index] = true
	r.stateMu.Unlock()
	if dup {
		r.finish(fmt.Errorf("%w: duplicate %s channel", protocol.ErrProtocol, dc.Label()))
		return
	}
	in := &inbound{r: r, dc: dc}
	dc.OnMessage(in.onMessage)
	dc.OnClose(func() { r.peerGone(ErrPeerClosed) })
}

func (r *receiverRun) drive() error {
	if err := r.hello(false); err != nil {
		return err
	}
	var collector protocol.ManifestCollector
	var manifest protocol.Manifest
	for {
		m, err := r.expect(protocol.TypeManifest)
		if err != nil {
			return err
		}
		mf, done, err := collector.Add(m)
		if err != nil {
			return err
		}
		if done {
			manifest = mf
			break
		}
	}
	if err := checkReserved(manifest); err != nil {
		return err
	}

	ok, err := r.confirm(r.ctx, manifest)
	if err != nil {
		if r.finished() {
			return errFinished
		}
		return fmt.Errorf("asking for consent: %w", err)
	}
	if !ok {
		if err := r.sendControl(protocol.Message{T: protocol.TypeReject, Reason: "declined"}); err != nil {
			return err
		}
		return ErrRejected
	}

	if err := r.store.Prepare(); err != nil {
		return err
	}
	for _, e := range manifest.Entries {
		if e.Dir {
			if err := r.store.Mkdir(e); err != nil {
				return err
			}
		}
	}

	r.stateMu.Lock()
	r.manifest = manifest
	r.fileCount = manifest.Files()
	r.accepted = true
	r.start = time.Now()
	r.stateMu.Unlock()
	r.rep.Start(manifest)
	r.touch()
	r.transferring.Store(true)
	if err := r.sendControl(protocol.Message{T: protocol.TypeAccept}); err != nil {
		return err
	}
	if manifest.Files() == 0 {
		r.markComplete()
	}

	// Wait for every file, then for the sender's done (or its departure).
	for {
		select {
		case <-r.completed:
			return r.awaitDone()
		default:
		}
		select {
		case <-r.completed:
			return r.awaitDone()
		case m := <-r.messages:
			if m.T == protocol.TypeDone && r.complete.Load() {
				// The last file was confirmed while this loop was waiting.
				r.finish(nil)
				return nil
			}
			return fmt.Errorf("%w: unexpected %q message during transfer", protocol.ErrProtocol, m.T)
		case <-r.done:
			return errFinished
		}
	}
}

func (r *receiverRun) awaitDone() error {
	timer := time.NewTimer(doneGrace)
	defer timer.Stop()
	select {
	case m := <-r.messages:
		if m.T != protocol.TypeDone {
			return fmt.Errorf("%w: expected done, got %q", protocol.ErrProtocol, m.T)
		}
	case <-timer.C:
	case <-r.done:
		return errFinished
	}
	r.finish(nil)
	return nil
}

func (r *receiverRun) markComplete() {
	r.complete.Store(true)
	r.transferring.Store(false)
	close(r.completed)
}

// inbound is the receive state of one lane. Its callback runs on the lane's
// pion read loop, so messages are handled one at a time in order.
type inbound struct {
	r      *receiverRun
	dc     *webrtc.DataChannel
	entry  protocol.Entry
	active *Partial
}

func (in *inbound) onMessage(msg webrtc.DataChannelMessage) {
	r := in.r
	if r.finished() {
		in.abort()
		return
	}
	r.touch()
	if err := in.handle(msg); err != nil {
		in.abort()
		r.finish(err)
	}
}

func (in *inbound) abort() {
	if in.active != nil {
		in.active.Abort()
		in.active = nil
	}
}

func (in *inbound) handle(msg webrtc.DataChannelMessage) error {
	r := in.r
	r.stateMu.Lock()
	accepted := r.accepted
	r.stateMu.Unlock()
	if !accepted {
		return fmt.Errorf("%w: file data before the transfer was accepted", protocol.ErrProtocol)
	}

	if !msg.IsString {
		if in.active == nil {
			return fmt.Errorf("%w: file data before begin", protocol.ErrProtocol)
		}
		if in.active.Written()+int64(len(msg.Data)) > in.entry.Size {
			return fmt.Errorf("%w: more data than the declared size of %q", protocol.ErrProtocol, in.entry.Path)
		}
		if err := in.active.Write(msg.Data); err != nil {
			return err
		}
		r.rep.Progress(int64(len(msg.Data)))
		return nil
	}

	m, err := protocol.Decode(msg.Data)
	if err != nil {
		return err
	}
	switch m.T {
	case protocol.TypeBegin:
		return in.begin(m)
	case protocol.TypeEnd:
		return in.end(m)
	default:
		return fmt.Errorf("%w: unexpected %q message on a lane", protocol.ErrProtocol, m.T)
	}
}

func (in *inbound) begin(m protocol.Message) error {
	r := in.r
	if in.active != nil {
		return fmt.Errorf("%w: begin while %q is still open", protocol.ErrProtocol, in.entry.Path)
	}
	if m.Offset != 0 {
		return fmt.Errorf("%w: unexpected offset %d", protocol.ErrProtocol, m.Offset)
	}
	r.stateMu.Lock()
	entries := r.manifest.Entries
	valid := m.ID < len(entries) && !entries[m.ID].Dir && !r.started[m.ID]
	if valid {
		r.started[m.ID] = true
	}
	r.stateMu.Unlock()
	if !valid {
		return fmt.Errorf("%w: begin for unknown or repeated entry %d", protocol.ErrProtocol, m.ID)
	}
	e := entries[m.ID]
	p, err := r.store.Create(e)
	if err != nil {
		return err
	}
	in.entry, in.active = e, p
	r.rep.FileStart(e)
	return nil
}

func (in *inbound) end(m protocol.Message) error {
	r := in.r
	if in.active == nil || m.ID != in.entry.ID {
		return fmt.Errorf("%w: end for entry %d that is not open on this lane", protocol.ErrProtocol, m.ID)
	}
	if got := in.active.Written(); got != in.entry.Size {
		return fmt.Errorf("%w: %q ended after %d of %d bytes", protocol.ErrProtocol, in.entry.Path, got, in.entry.Size)
	}
	p, e := in.active, in.entry
	in.active = nil
	// Flushing and syncing a large file can take a while; keep both sides'
	// idle watchdogs informed.
	stop := r.heartbeat()
	dest, err := p.Commit(m.SHA256)
	stop()
	if err != nil {
		return err
	}

	r.stateMu.Lock()
	r.saved = append(r.saved, dest)
	r.files++
	r.committed++
	last := r.committed == r.fileCount
	r.stateMu.Unlock()
	// Mark completion before the final ack, so the sender's done (which can
	// only follow the ack) always finds the transfer complete.
	if last {
		r.markComplete()
	}
	if err := r.sendControl(protocol.Message{T: protocol.TypeAck, ID: e.ID}); err != nil {
		return err
	}
	r.rep.FileDone(e, dest)
	return nil
}

// checkReserved rejects entries that would live inside the staging directory.
// A plain file named like it is allowed; publishing gives it another name.
func checkReserved(m protocol.Manifest) error {
	for _, e := range m.Entries {
		first, _, nested := strings.Cut(e.Path, "/")
		if strings.EqualFold(first, StagingDir) && (nested || e.Dir) {
			return fmt.Errorf("%w: %q uses the reserved name %s", protocol.ErrProtocol, protocol.SanitizeText(e.Path), StagingDir)
		}
	}
	return nil
}
