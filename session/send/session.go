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
