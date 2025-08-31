package send

import (
	"github.com/afsan7/beam/lib"
	"github.com/pion/webrtc/v3"
)

// Struct to manage Datachannels and PeerConnection
type Session struct {
	PeerConnection *webrtc.PeerConnection

	dataChannel *webrtc.DataChannel
	controlDone chan struct{}

	// Maximum buffer capacity for each data channel.
	bufferThreshold uint64

	done       chan struct{}
	gatherDone <-chan struct{}
	stop       chan struct{}

	channels      []*lib.Document
	channelsCount int32
	channelsDone  int32

	consent     chan bool
	consentDone bool

	//start time of the transaction
	globalStartTime int64
}

// NewSession creates and returns a new Session object with default values.
func NewSession(numberOfFiles int) *Session {
	return &Session{
		controlDone:     make(chan struct{}, 1),
		done:            make(chan struct{}),
		stop:            make(chan struct{}, 1),
		bufferThreshold: 512 * 1024, // 512KiB
		channels:        make([]*lib.Document, numberOfFiles),
		channelsCount:   0,
		channelsDone:    0,
		consent:         make(chan bool),
		consentDone:     false,
	}
}
