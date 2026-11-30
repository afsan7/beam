package send

import (
	"bufio"
	"io"
	"os"
	"sync"

	"github.com/afsan7/beam/lib"
	"github.com/pion/webrtc/v3"
)

// Session owns the sender-side WebRTC connection and per-file transfer state.
type Session struct {
	PeerConnection *webrtc.PeerConnection

	// Output receives human-readable status, the encoded SDP, and progress.
	// Nil means standard output.
	Output io.Writer
	// NewPeerConnection overrides peer connection construction, for example to
	// use a loopback-only setting engine in tests. Nil uses pion defaults.
	NewPeerConnection func(webrtc.Configuration) (*webrtc.PeerConnection, error)

	input *bufio.Reader

	dataChannel *webrtc.DataChannel
	gatherDone  <-chan struct{}
	done        chan struct{}

	// Maximum buffer capacity for each data channel before back-pressure kicks in.
	bufferThreshold uint64

	mu        sync.Mutex
	closeOnce sync.Once
	closing   bool

	channels      []*lib.Document
	metadataSent  []chan struct{}
	ready         []chan struct{}
	readyReceived []bool

	consent         chan bool
	consentDone     bool
	consentAccepted bool

	// beforeReadyWait is a test seam for synchronizing local transfer tests.
	beforeMetadataWait func(int)
	beforeReadyWait    func(int)

	transferComplete bool
	globalStartTime  int64
}

// NewSession creates a sender session with one slot per file. An optional input
// reader can be supplied for signaling; the session buffers and retains it for
// every prompt. The default is standard input.
func NewSession(numberOfFiles int, input ...io.Reader) *Session {
	var source io.Reader = os.Stdin
	if len(input) > 0 && input[0] != nil {
		source = input[0]
	}
	reader, ok := source.(*bufio.Reader)
	if !ok {
		reader = bufio.NewReader(source)
	}
	return &Session{
		input:           reader,
		done:            make(chan struct{}),
		bufferThreshold: 512 * 1024, // 512KiB
		channels:        make([]*lib.Document, numberOfFiles),
		metadataSent:    make([]chan struct{}, numberOfFiles),
		ready:           make([]chan struct{}, numberOfFiles),
		readyReceived:   make([]bool, numberOfFiles),
		consent:         make(chan bool, 1),
	}
}

func (s *Session) ensureFileSignalsLocked(index int) {
	for len(s.metadataSent) <= index {
		s.metadataSent = append(s.metadataSent, nil)
	}
	for len(s.ready) <= index {
		s.ready = append(s.ready, nil)
	}
	for len(s.readyReceived) <= index {
		s.readyReceived = append(s.readyReceived, false)
	}
	if s.metadataSent[index] == nil {
		s.metadataSent[index] = make(chan struct{})
	}
	if s.ready[index] == nil {
		s.ready[index] = make(chan struct{})
	}
}

func (s *Session) out() io.Writer {
	if s.Output != nil {
		return s.Output
	}
	return os.Stdout
}
