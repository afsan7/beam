// Package transfer runs the sending and receiving ends of a Beam transfer over
// a WebRTC peer connection, speaking the protocol defined in internal/protocol.
//
// Both ends follow the same lifecycle: build a peer connection, exchange
// session descriptions through a Signaler, wait for the control channel, then
// drive the protocol from a single goroutine that consumes control messages.
// File data moves on lane channels whose callbacks run on pion goroutines. Any
// failure, cancellation, or peer departure ends the session through finish,
// which records the first terminal error and closes done; Run then tears the
// connection down and returns that error.
package transfer

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/afsan7/beam/internal/protocol"
	"github.com/pion/webrtc/v4"
)

// Signaler exchanges session descriptions with the remote peer. The sender
// sends its offer and receives an answer; the receiver does the reverse.
type Signaler interface {
	Send(ctx context.Context, desc webrtc.SessionDescription) error
	Receive(ctx context.Context) (webrtc.SessionDescription, error)
}

// PeerFactory creates a configured peer connection.
type PeerFactory func() (*webrtc.PeerConnection, error)

// Reporter receives progress events. Implementations must be safe for
// concurrent use and must not block.
type Reporter interface {
	// Status reports a lifecycle step, such as connecting or waiting for consent.
	Status(msg string)
	// Start is called once the receiver has accepted the manifest.
	Start(m protocol.Manifest)
	// FileStart is called when a file begins streaming.
	FileStart(e protocol.Entry)
	// Progress reports n more bytes moved.
	Progress(n int64)
	// FileDone is called when a file is confirmed on disk. dest is the saved
	// path relative to the output directory on the receiver, and the manifest
	// path on the sender.
	FileDone(e protocol.Entry, dest string)
}

// Options are shared by Sender and Receiver.
type Options struct {
	// NewPeer creates the peer connection. Required.
	NewPeer PeerFactory
	// Signaler exchanges session descriptions. Required.
	Signaler Signaler
	// Reporter receives progress events. Nil discards them.
	Reporter Reporter
	// ConnectTimeout bounds the wait for the connection after the session
	// descriptions are exchanged. Zero means DefaultConnectTimeout.
	ConnectTimeout time.Duration
	// IdleTimeout fails a transfer in progress when no data or control
	// messages move for this long. Zero means DefaultIdleTimeout.
	IdleTimeout time.Duration
	// ReplyTimeout bounds how long a receiver waits for the sender to use its
	// reply, which may involve a person copying it between machines. Zero
	// means DefaultReplyTimeout.
	ReplyTimeout time.Duration
}

// Defaults for Options.
const (
	DefaultConnectTimeout = 30 * time.Second
	DefaultIdleTimeout    = 60 * time.Second
	DefaultReplyTimeout   = 10 * time.Minute
	gatherTimeout         = 10 * time.Second
	flushTimeout          = 2 * time.Second
	doneGrace             = 10 * time.Second
	keepaliveInterval     = 2 * time.Second
	// reconnectGrace is how long an established connection may stay
	// disconnected before the session fails. Peer factories disable pion's own
	// ICE failure timeout so that a slow manual paste does not fail the
	// connection before it is first established.
	reconnectGrace = 30 * time.Second
)

// Result summarizes a finished transfer.
type Result struct {
	// Files is the number of files confirmed on disk.
	Files int
	// Bytes is the total size of those files.
	Bytes int64
	// Duration covers the time from acceptance to completion.
	Duration time.Duration
	// Saved lists the receiver's output paths, relative to its directory.
	Saved []string
}

// Terminal errors. Use errors.Is to test for them.
var (
	ErrRejected         = errors.New("transfer declined")
	ErrPeerClosed       = errors.New("the other side closed the connection")
	ErrConnectionFailed = errors.New("connection failed")
	ErrConnectTimeout   = errors.New("timed out connecting to the other side")
	ErrStalled          = errors.New("transfer stalled")
	ErrVersionMismatch  = errors.New("incompatible Beam versions")
)

// PeerError is an error the remote peer reported before ending the session.
type PeerError struct {
	Reason string
}

func (e *PeerError) Error() string {
	return "the other side reported an error: " + e.Reason
}

// errFinished is returned by blocking helpers once the session has ended; the
// session's own error is what Run reports.
var errFinished = errors.New("session finished")

type nopReporter struct{}

func (nopReporter) Status(string)                   {}
func (nopReporter) Start(protocol.Manifest)         {}
func (nopReporter) FileStart(protocol.Entry)        {}
func (nopReporter) Progress(int64)                  {}
func (nopReporter) FileDone(protocol.Entry, string) {}

// session holds the lifecycle state shared by both ends.
type session struct {
	opts Options
	rep  Reporter
	pc   *webrtc.PeerConnection

	done chan struct{}
	once sync.Once
	err  error

	// ctx is cancelled when the session finishes, so every blocking call that
	// takes it returns promptly on failure or cancellation.
	ctx    context.Context
	cancel context.CancelFunc

	mu      sync.Mutex
	control *webrtc.DataChannel

	controlOpen chan struct{}
	openOnce    sync.Once
	messages    chan protocol.Message

	iceConnected chan struct{}
	iceOnce      sync.Once
	// disconnects counts transitions to disconnected, so a reconnect timer
	// can tell whether the connection recovered in the meantime.
	disconnects atomic.Int64
	connected   atomic.Bool

	transferring atomic.Bool
	lastActivity atomic.Int64
	// complete is set once every file is confirmed, so a peer that closes
	// right after the final acknowledgment is not treated as a failure.
	complete atomic.Bool
}

func newSession(parent context.Context, opts Options) (*session, error) {
	if opts.NewPeer == nil || opts.Signaler == nil {
		return nil, errors.New("transfer: NewPeer and Signaler are required")
	}
	if opts.ConnectTimeout <= 0 {
		opts.ConnectTimeout = DefaultConnectTimeout
	}
	if opts.IdleTimeout <= 0 {
		opts.IdleTimeout = DefaultIdleTimeout
	}
	if opts.ReplyTimeout <= 0 {
		opts.ReplyTimeout = DefaultReplyTimeout
	}
	rep := opts.Reporter
	if rep == nil {
		rep = nopReporter{}
	}
	pc, err := opts.NewPeer()
	if err != nil {
		return nil, fmt.Errorf("creating peer connection: %w", err)
	}
	ctx, cancel := context.WithCancel(parent)
	s := &session{
		opts:         opts,
		rep:          rep,
		pc:           pc,
		done:         make(chan struct{}),
		ctx:          ctx,
		cancel:       cancel,
		controlOpen:  make(chan struct{}),
		messages:     make(chan protocol.Message, 64),
		iceConnected: make(chan struct{}),
	}
	s.touch()

	pc.OnICEConnectionStateChange(func(state webrtc.ICEConnectionState) {
		if state == webrtc.ICEConnectionStateConnected || state == webrtc.ICEConnectionStateCompleted {
			s.iceOnce.Do(func() { close(s.iceConnected) })
		}
	})
	pc.OnConnectionStateChange(func(state webrtc.PeerConnectionState) {
		switch state {
		case webrtc.PeerConnectionStateConnected:
			if s.connected.Swap(true) {
				s.rep.Status("Connection recovered")
			} else {
				s.rep.Status("Connected")
			}
			s.disconnects.Add(1)
		case webrtc.PeerConnectionStateDisconnected:
			if !s.connected.Load() {
				return
			}
			s.rep.Status("Connection interrupted; waiting for it to recover")
			gen := s.disconnects.Add(1)
			time.AfterFunc(reconnectGrace, func() {
				if s.disconnects.Load() == gen {
					s.peerGone(fmt.Errorf("%w: disconnected for %s", ErrConnectionFailed, reconnectGrace))
				}
			})
		case webrtc.PeerConnectionStateFailed:
			s.peerGone(ErrConnectionFailed)
		case webrtc.PeerConnectionStateClosed:
			s.peerGone(ErrPeerClosed)
		}
	})

	go func() {
		select {
		case <-parent.Done():
			s.finish(parent.Err())
		case <-s.done:
		}
	}()
	go s.watchIdle()
	return s, nil
}

// finish records the session's terminal error (nil for success) and ends it.
// Only the first call has any effect.
func (s *session) finish(err error) {
	s.once.Do(func() {
		s.err = err
		close(s.done)
		s.cancel()
	})
}

func (s *session) finished() bool {
	select {
	case <-s.done:
		return true
	default:
		return false
	}
}

// peerGone ends the session when the connection drops. After every file has
// been confirmed, the departure is the normal end of the transfer.
func (s *session) peerGone(err error) {
	if s.complete.Load() {
		s.finish(nil)
		return
	}
	s.finish(err)
}

func (s *session) touch() { s.lastActivity.Store(time.Now().UnixNano()) }

func (s *session) watchIdle() {
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for {
		select {
		case <-s.done:
			return
		case <-tick.C:
			if !s.transferring.Load() {
				continue
			}
			idle := time.Since(time.Unix(0, s.lastActivity.Load()))
			if idle > s.opts.IdleTimeout {
				s.finish(fmt.Errorf("%w: no progress for %s", ErrStalled, s.opts.IdleTimeout.Round(time.Second)))
			}
		}
	}
}

// attachControl wires the control channel's callbacks. Text messages are
// decoded and queued for the driving goroutine in order.
func (s *session) attachControl(dc *webrtc.DataChannel) {
	s.mu.Lock()
	s.control = dc
	s.mu.Unlock()

	dc.OnOpen(func() { s.openOnce.Do(func() { close(s.controlOpen) }) })
	dc.OnClose(func() { s.peerGone(ErrPeerClosed) })
	dc.OnMessage(func(msg webrtc.DataChannelMessage) {
		s.touch()
		if !msg.IsString {
			s.finish(fmt.Errorf("%w: binary message on the control channel", protocol.ErrProtocol))
			return
		}
		m, err := protocol.Decode(msg.Data)
		if err != nil {
			s.finish(err)
			return
		}
		switch m.T {
		case protocol.TypeError:
			// Handle at once: the peer usually closes right after sending it.
			s.finish(&PeerError{Reason: m.Reason})
			return
		case protocol.TypeKeepalive:
			return // touch above is all it is for
		}
		select {
		case s.messages <- m:
		case <-s.done:
		}
	})
}

// recv returns the next control message, or errFinished once the session ends.
func (s *session) recv() (protocol.Message, error) {
	select {
	case m := <-s.messages:
		if m.T == protocol.TypeError {
			s.finish(&PeerError{Reason: m.Reason})
			return m, errFinished
		}
		return m, nil
	case <-s.done:
		return protocol.Message{}, errFinished
	}
}

// expect returns the next control message, failing the session if its type
// is not one of want.
func (s *session) expect(want ...protocol.Type) (protocol.Message, error) {
	m, err := s.recv()
	if err != nil {
		return m, err
	}
	for _, t := range want {
		if m.T == t {
			return m, nil
		}
	}
	s.finish(fmt.Errorf("%w: unexpected %q message", protocol.ErrProtocol, m.T))
	return m, errFinished
}

func (s *session) sendControl(m protocol.Message) error {
	s.mu.Lock()
	dc := s.control
	s.mu.Unlock()
	if dc == nil {
		return errors.New("control channel is not open")
	}
	return sendMessage(dc, m)
}

func sendMessage(dc *webrtc.DataChannel, m protocol.Message) error {
	data, err := protocol.Encode(m)
	if err != nil {
		return err
	}
	if err := dc.SendText(string(data)); err != nil {
		return fmt.Errorf("sending %s: %w", m.T, err)
	}
	return nil
}

// hello exchanges protocol versions. The sender speaks first.
func (s *session) hello(first bool) error {
	if first {
		if err := s.sendControl(protocol.Message{T: protocol.TypeHello, Version: protocol.Version}); err != nil {
			return err
		}
	}
	m, err := s.expect(protocol.TypeHello)
	if err != nil {
		return err
	}
	if m.Version != protocol.Version {
		return fmt.Errorf("%w: this side speaks protocol %d, the other side %d", ErrVersionMismatch, protocol.Version, m.Version)
	}
	if !first {
		return s.sendControl(protocol.Message{T: protocol.TypeHello, Version: protocol.Version})
	}
	return nil
}

// waitConnected waits for the control channel to open, within
// ConnectTimeout. A receiver first waits, within ReplyTimeout, for ICE to
// connect, because that only starts once the sender has its reply.
func (s *session) waitConnected(receiver bool) error {
	if receiver {
		timer := time.NewTimer(s.opts.ReplyTimeout)
		defer timer.Stop()
		select {
		case <-s.iceConnected:
		case <-s.controlOpen:
			return nil
		case <-s.done:
			return errFinished
		case <-timer.C:
			return fmt.Errorf("%w: the sender did not use this reply within %s", ErrConnectTimeout, s.opts.ReplyTimeout)
		}
	}
	timer := time.NewTimer(s.opts.ConnectTimeout)
	defer timer.Stop()
	select {
	case <-s.controlOpen:
		return nil
	case <-s.done:
		return errFinished
	case <-timer.C:
		return fmt.Errorf("%w after %s", ErrConnectTimeout, s.opts.ConnectTimeout)
	}
}

// heartbeat keeps the session (and, through keepalive messages, the peer)
// from treating a long local operation as a stall. Call the returned function
// when the operation ends.
func (s *session) heartbeat() (stop func()) {
	// The keepalives protect the peer's watchdog, whose timeout is unknown
	// here, so use a short fixed interval (shorter only for tiny local ones).
	interval := max(min(keepaliveInterval, s.opts.IdleTimeout/4), 50*time.Millisecond)
	quit := make(chan struct{})
	go func() {
		tick := time.NewTicker(interval)
		defer tick.Stop()
		for {
			select {
			case <-quit:
				return
			case <-s.done:
				return
			case <-tick.C:
				s.touch()
				_ = s.sendControl(protocol.Message{T: protocol.TypeKeepalive})
			}
		}
	}()
	var once sync.Once
	return func() { once.Do(func() { close(quit); s.touch() }) }
}

// gather sets the local description and waits, bounded, for ICE gathering.
// Candidates found before the bound are still included.
func (s *session) gather(desc webrtc.SessionDescription) error {
	gathered := webrtc.GatheringCompletePromise(s.pc)
	if err := s.pc.SetLocalDescription(desc); err != nil {
		return fmt.Errorf("setting local description: %w", err)
	}
	timer := time.NewTimer(gatherTimeout)
	defer timer.Stop()
	select {
	case <-gathered:
	case <-timer.C:
	case <-s.done:
		return errFinished
	}
	return nil
}

// close tells the peer why the session failed (when the failure is local),
// lets queued control messages flush briefly, and closes the peer connection.
func (s *session) close() {
	err := s.err
	var peerErr *PeerError
	if err != nil && !errors.As(err, &peerErr) && !errors.Is(err, ErrRejected) &&
		!errors.Is(err, ErrPeerClosed) && !errors.Is(err, ErrConnectionFailed) {
		_ = s.sendControl(protocol.Message{T: protocol.TypeError, Reason: publicReason(err)})
	}
	s.flushControl()
	_ = s.pc.Close()
}

// flushControl waits briefly for queued control messages to leave.
func (s *session) flushControl() {
	s.mu.Lock()
	dc := s.control
	s.mu.Unlock()
	if dc == nil {
		return
	}
	deadline := time.Now().Add(flushTimeout)
	for dc.BufferedAmount() > 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
}

// publicReason describes a local failure to the peer without revealing local
// paths or other details.
func publicReason(err error) string {
	switch {
	case errors.Is(err, context.Canceled):
		return "cancelled"
	case errors.Is(err, ErrStalled):
		return "transfer stalled"
	case errors.Is(err, ErrVersionMismatch):
		return fmt.Sprintf("incompatible versions (protocol %d)", protocol.Version)
	case errors.Is(err, protocol.ErrProtocol):
		return err.Error()
	case errors.Is(err, errSourceChanged):
		return "a source file changed during the transfer"
	case errors.Is(err, ErrChecksumMismatch):
		return "checksum mismatch"
	case errors.Is(err, errWrite):
		return "could not save a file"
	}
	return "internal error"
}
