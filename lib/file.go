package lib

import (
	"github.com/pion/webrtc/v3"
	"os"
)

type Metadata struct {
	Name string `json:"name"`
	Size uint64 `json:"size"`
}

type Document struct {
	*Metadata
	MetaDataDone bool
	File         *os.File
	Packet       []byte
	DC           *webrtc.DataChannel
	DCdone       chan struct{}
	DCclose      chan struct{}
	StartTime    int64
}
