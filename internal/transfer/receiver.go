package transfer

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/afsan7/beam/internal/protocol"
	"github.com/pion/webrtc/v4"
)

// ReceiverOptions configure a Receiver.
type ReceiverOptions struct {
	Options
	// Dir is the output directory. It is created, if missing, only once the
	// transfer is accepted.
	Dir string
	// Confirm decides whether to accept the offered manifest. Required.
	Confirm func(ctx context.Context, m protocol.Manifest) (bool, error)
}

// Receiver accepts one transfer into a directory.
type Receiver struct {
	opts ReceiverOptions

	// answerDelay postpones answers for extra connections (tests only).
	answerDelay time.Duration
}

// NewReceiver returns a receiver.
func NewReceiver(opts ReceiverOptions) *Receiver {
	return &Receiver{opts: opts}
}

// rxFile tracks the segments of one file being received.
type rxFile struct {
	partial  *Partial
	started  map[int64]bool
	finished int
	total    int
}

type receiverRun struct {
	*session
	store   *Store
	confirm func(context.Context, protocol.Manifest) (bool, error)
	start   time.Time

	// accepted is read on every lane message, so it is atomic.
	accepted atomic.Bool

	stateMu   sync.Mutex
	manifest  protocol.Manifest
	lanes     map[int]bool
	conns     map[int]bool
	rx        map[int]*rxFile
	saved     []string
	files     int
	fileCount int

	connWG      sync.WaitGroup
	completed   chan struct{}
	answerDelay time.Duration

	// folders maps each incoming top-level folder to the name it is saved
	// under. Written by drive before accept, read-only afterwards.
	folders map[string]string
	// placed lists reserved folder names in order, for cleanup.
	placedMu sync.Mutex
	placed   []string
}

func (r *receiverRun) reserved() []string {
	r.placedMu.Lock()
	defer r.placedMu.Unlock()
	return append([]string(nil), r.placed...)
}

// Run receives one transfer. It returns nil once every offered file has been
// verified and saved, ErrRejected if the transfer is declined, and otherwise
// the first error that ended the session. Incomplete files are removed.
func (rcv *Receiver) Run(ctx context.Context) (Result, error) {
	if rcv.opts.Confirm == nil {
		return Result{}, errors.New("transfer: Confirm is required")
	}
	s, err := newSession(ctx, rcv.opts.Options)
	if err != nil {
		return Result{}, err
	}
	r := &receiverRun{
		session:     s,
		answerDelay: rcv.answerDelay,
		store:       NewStore(rcv.opts.Dir),
		confirm:     rcv.opts.Confirm,
		lanes:       map[int]bool{},
		conns:       map[int]bool{},
		rx:          map[int]*rxFile{},
		completed:   make(chan struct{}),
	}

	var driver sync.WaitGroup
	if err := r.setup(&driver); err != nil {
		s.finish(err)
	}
	<-s.done
	s.close()
	driver.Wait()
	r.connWG.Wait()
	if s.err != nil {
		// Leave nothing behind for a failed transfer but files it saved.
		r.store.RemoveEmptyFolders(r.reserved())
	}
	_ = r.store.Close()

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
	primary := r.peers[0]
	r.pc.OnDataChannel(func(dc *webrtc.DataChannel) { r.onDataChannel(dc, primary) })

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
	if err := r.gather(r.pc, answer); err != nil {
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

// onDataChannel admits the channels a connection may carry: the control
// channel on the primary connection, and lane N only on connection N.
func (r *receiverRun) onDataChannel(dc *webrtc.DataChannel, p *peer) {
	conn := p.index
	if dc.Label() == protocol.ControlLabel && conn == 0 {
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
	if err == nil && index != conn {
		err = fmt.Errorf("%w: %s on connection %d", protocol.ErrProtocol, dc.Label(), conn)
	}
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
	in := &inbound{r: r, peer: p}
	dc.OnMessage(in.onMessage)
	dc.OnClose(func() {
		if p.required() {
			r.peerGone(ErrPeerClosed)
		}
	})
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
	notices, err := r.placeFolders(manifest)
	if err != nil {
		return err
	}
	for _, e := range manifest.Entries {
		if e.Dir {
			if err := r.store.Mkdir(r.dest(e.Path), e.Mode); err != nil {
				return err
			}
		}
	}

	r.stateMu.Lock()
	r.manifest = manifest
	r.fileCount = manifest.Files()
	r.start = time.Now()
	r.stateMu.Unlock()
	r.accepted.Store(true)
	r.rep.Start(manifest)
	for _, n := range notices {
		r.rep.Notice(n)
	}
	r.touch()
	r.transferring.Store(true)
	if err := r.sendControl(protocol.Message{T: protocol.TypeAccept}); err != nil {
		return err
	}
	if r.fileCount == 0 {
		r.markComplete()
	}

	// Serve extra-connection offers until every file is saved, then wait for
	// the sender's done (or its departure).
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
			switch {
			case m.T == protocol.TypePeerOffer:
				if err := r.acceptConnection(m); err != nil {
					return err
				}
			case m.T == protocol.TypeDone && r.complete.Load():
				// The last file was confirmed while this loop was waiting.
				r.finish(nil)
				return nil
			default:
				return fmt.Errorf("%w: unexpected %q message during transfer", protocol.ErrProtocol, m.T)
			}
		case <-r.done:
			return errFinished
		}
	}
}

// acceptConnection answers the sender's offer for extra connection m.Conn.
// The answer is prepared in the background so the control loop keeps going.
// An offer that is not a valid session description is a protocol violation;
// any other failure only drops this optional connection (the sender then
// never hears back and carries on without it).
func (r *receiverRun) acceptConnection(m protocol.Message) error {
	r.stateMu.Lock()
	dup := r.conns[m.Conn]
	r.conns[m.Conn] = true
	r.stateMu.Unlock()
	if dup {
		return fmt.Errorf("%w: repeated offer for connection %d", protocol.ErrProtocol, m.Conn)
	}
	pc, err := r.opts.NewPeer()
	if err != nil {
		return nil // optional; the sender carries on without it
	}
	p := r.addPeer(pc, m.Conn)
	pc.OnDataChannel(func(dc *webrtc.DataChannel) { r.onDataChannel(dc, p) })

	r.connWG.Add(1)
	go func() {
		defer r.connWG.Done()
		err := pc.SetRemoteDescription(webrtc.SessionDescription{Type: webrtc.SDPTypeOffer, SDP: m.SDP})
		if err != nil {
			r.finish(fmt.Errorf("%w: bad offer for connection %d: %v", protocol.ErrProtocol, m.Conn, err))
			return
		}
		if r.answerDelay > 0 {
			select {
			case <-time.After(r.answerDelay):
			case <-r.done:
				return
			}
		}
		answer, err := pc.CreateAnswer(nil)
		if err == nil {
			err = r.gather(pc, answer)
		}
		if err == nil {
			err = r.sendControl(protocol.Message{T: protocol.TypePeerAnswer, Conn: m.Conn, SDP: pc.LocalDescription().SDP})
		}
		if err != nil {
			p.abandon()
		}
	}()
	return nil
}

func (r *receiverRun) awaitDone() error {
	timer := time.NewTimer(doneGrace)
	defer timer.Stop()
	for {
		select {
		case m := <-r.messages:
			switch m.T {
			case protocol.TypeDone:
				r.finish(nil)
				return nil
			case protocol.TypePeerOffer:
				continue // too late to be useful
			}
			return fmt.Errorf("%w: expected done, got %q", protocol.ErrProtocol, m.T)
		case <-timer.C:
			r.finish(nil)
			return nil
		case <-r.done:
			return errFinished
		}
	}
}

func (r *receiverRun) markComplete() {
	r.complete.Store(true)
	r.transferring.Store(false)
	close(r.completed)
}

// inbound is the receive state of one lane. Its callback runs on the lane's
// pion read loop, so messages are handled one at a time in order.
type inbound struct {
	r *receiverRun
	// peer becomes required on the lane's first message: only then has the
	// sender certainly committed to the connection (it may abandon one whose
	// lane it has not seen open, even if this side has).
	peer   *peer
	opened bool
	entry  protocol.Entry
	file   *rxFile
	seg    *Segment
}

func (in *inbound) onMessage(msg webrtc.DataChannelMessage) {
	r := in.r
	if r.finished() {
		return
	}
	r.touch()
	if !in.opened {
		in.opened = true
		in.peer.markOpened()
	}
	if err := in.handle(msg); err != nil {
		if in.file != nil {
			in.file.partial.Abort()
		}
		r.finish(err)
	}
}

func (in *inbound) handle(msg webrtc.DataChannelMessage) error {
	r := in.r
	if !r.accepted.Load() {
		return fmt.Errorf("%w: file data before the transfer was accepted", protocol.ErrProtocol)
	}

	if !msg.IsString {
		if in.seg == nil {
			return fmt.Errorf("%w: file data before begin", protocol.ErrProtocol)
		}
		if err := in.seg.Write(msg.Data); err != nil {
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
	if in.seg != nil {
		return fmt.Errorf("%w: begin while a segment of %q is still open", protocol.ErrProtocol, in.entry.Path)
	}
	r.stateMu.Lock()
	entries := r.manifest.Entries
	if m.ID >= len(entries) || entries[m.ID].Dir {
		r.stateMu.Unlock()
		return fmt.Errorf("%w: begin for unknown entry %d", protocol.ErrProtocol, m.ID)
	}
	e := entries[m.ID]
	if !protocol.ValidSegment(e.Size, m.Offset) {
		r.stateMu.Unlock()
		return fmt.Errorf("%w: invalid segment offset %d for %q", protocol.ErrProtocol, m.Offset, e.Path)
	}
	f := r.rx[m.ID]
	r.stateMu.Unlock()

	if f == nil {
		// Create the staging file without holding the lock other lanes need
		// for every message; another lane may race to create it too.
		p, err := r.store.Create(e, r.dest(e.Path))
		if err != nil {
			return err
		}
		r.stateMu.Lock()
		if f = r.rx[m.ID]; f == nil {
			f = &rxFile{partial: p, started: map[int64]bool{}, total: protocol.Segments(e.Size)}
			r.rx[m.ID] = f
			p = nil
		}
		r.stateMu.Unlock()
		if p != nil {
			p.Abort()
		} else {
			r.rep.FileStart(e)
		}
	}

	r.stateMu.Lock()
	repeated := f.started[m.Offset]
	f.started[m.Offset] = true
	r.stateMu.Unlock()
	if repeated {
		return fmt.Errorf("%w: repeated segment %d of %q", protocol.ErrProtocol, m.Offset, e.Path)
	}
	in.entry, in.file = e, f
	in.seg = f.partial.Segment(m.Offset, protocol.SegmentLen(e.Size, m.Offset))
	return nil
}

func (in *inbound) end(m protocol.Message) error {
	r := in.r
	if in.seg == nil || m.ID != in.entry.ID || m.Offset != in.seg.off {
		return fmt.Errorf("%w: end for a segment that is not open on this lane", protocol.ErrProtocol)
	}
	if err := in.seg.Finish(m.SHA256); err != nil {
		return err
	}
	e, f := in.entry, in.file
	in.seg, in.file = nil, nil

	r.stateMu.Lock()
	f.finished++
	whole := f.finished == f.total
	r.stateMu.Unlock()
	if !whole {
		return nil
	}

	// Syncing a large file can take a while; keep both sides' idle
	// watchdogs informed.
	stop := r.heartbeat()
	dest, err := f.partial.Commit()
	stop()
	if err != nil {
		return err
	}

	r.stateMu.Lock()
	r.saved = append(r.saved, dest)
	r.files++
	last := r.files == r.fileCount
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

// placeFolders reserves an output name for every top-level folder in the
// manifest: its own name if free, otherwise the first free "name-N". An
// incoming folder is therefore never merged into an existing one, just as an
// incoming file never replaces an existing file.
func (r *receiverRun) placeFolders(m protocol.Manifest) ([]string, error) {
	modes := map[string]uint32{}
	var tops []string
	for _, e := range m.Entries {
		top, _, nested := strings.Cut(e.Path, "/")
		if !nested && !e.Dir {
			continue
		}
		if _, ok := modes[top]; !ok {
			tops = append(tops, top)
			modes[top] = 0o755
		}
		if e.Dir && !nested {
			modes[top] = e.Mode
		}
	}
	var notices []string
	r.folders = make(map[string]string, len(tops))
	for _, top := range tops {
		placed := false
		for i := 0; i < 10000 && !placed; i++ {
			name := top
			if i > 0 {
				name = withSuffix(top, fmt.Sprintf("-%d", i))
			}
			if strings.EqualFold(name, StagingDir) {
				continue
			}
			created, err := r.store.ReserveDir(name, modes[top])
			if err != nil {
				return nil, err
			}
			if created {
				r.folders[top] = name
				r.placedMu.Lock()
				r.placed = append(r.placed, name)
				r.placedMu.Unlock()
				placed = true
				if i > 0 {
					notices = append(notices, fmt.Sprintf("A folder named %s already exists here; saving the incoming one as %s", protocol.SanitizeText(top), protocol.SanitizeText(name)))
				}
			}
		}
		if !placed {
			return nil, fmt.Errorf("%w: no free name for folder %q", errWrite, top)
		}
	}
	return notices, nil
}

// dest maps a manifest path to its path in the output directory, following
// any renamed top-level folder.
func (r *receiverRun) dest(p string) string {
	top, rest, nested := strings.Cut(p, "/")
	name, ok := r.folders[top]
	if !ok {
		return p
	}
	if !nested {
		return name
	}
	return name + "/" + rest
}
