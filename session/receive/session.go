package receive

import (
	"bufio"
	"io"
	"os"
	"sync"

	"github.com/afsan7/beam/lib"
	"github.com/pion/webrtc/v3"
)

// Session owns the receiver-side WebRTC connection and per-file transfer state.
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

	downloadDir string

	mu        sync.Mutex
	closeOnce sync.Once

	channels  []*lib.Document
	received  []uint64
	completed []bool
	readySent []bool
	prepareMu map[int]*sync.Mutex

	// beforePrepareFile is a test seam for synchronizing local transfer tests.
	beforePrepareFile func(int)

	expectedFiles   int
	accepted        bool
	closing         bool
	globalStartTime int64
}

// NewSession creates a receiver session rooted at downloadDir. An optional
// input reader can be supplied for signaling and consent; the session buffers
// and retains it for both prompts. The default is standard input.
func NewSession(downloadDir string, input ...io.Reader) *Session {
	var source io.Reader = os.Stdin
	if len(input) > 0 && input[0] != nil {
		source = input[0]
	}
	reader, ok := source.(*bufio.Reader)
	if !ok {
		reader = bufio.NewReader(source)
	}
	return &Session{
		input:         reader,
		done:          make(chan struct{}),
		downloadDir:   downloadDir,
		expectedFiles: -1,
		prepareMu:     make(map[int]*sync.Mutex),
	}
}

func (s *Session) out() io.Writer {
	if s.Output != nil {
		return s.Output
	}
	return os.Stdout
}
