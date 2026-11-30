package send

import (
	"encoding/json"
	"fmt"
	"log"
	"os"

	"github.com/afsan7/beam/lib"
	"github.com/pion/webrtc/v3"
)

// SetupConnection is the top-level entry point. It creates the WebRTC peer
// connection, the control data channel, and one transfer channel per file path.
func (s *Session) SetupConnection(paths []string) error {
	if err := s.createConnection(); err != nil {
		return fmt.Errorf("creating peer connection: %w", err)
	}

	dc, err := s.PeerConnection.CreateDataChannel("control", nil)
	if err != nil {
		return fmt.Errorf("creating control data channel: %w", err)
	}
	s.dataChannel = dc

	s.handleState()
	s.dataChannel.OnOpen(s.handleOpen())
	s.dataChannel.OnMessage(s.handleControlMessage())

	for i, path := range paths {
		if err := s.createTransferChannel(path, i); err != nil {
			return fmt.Errorf("creating transfer channel for %s: %w", path, err)
		}
	}

	s.gatherDone = webrtc.GatheringCompletePromise(s.PeerConnection)

	offer, err := s.PeerConnection.CreateOffer(nil)
	if err != nil {
		return fmt.Errorf("creating offer: %w", err)
	}

	if err := s.PeerConnection.SetLocalDescription(offer); err != nil {
		return fmt.Errorf("setting local description: %w", err)
	}

	<-s.gatherDone

	encoded, err := lib.Encode(*s.PeerConnection.LocalDescription())
	if err != nil {
		return fmt.Errorf("encoding SDP offer: %w", err)
	}

	fmt.Fprintln(s.out(), "Send this SDP offer to the receiver:")
	fmt.Fprintln(s.out(), encoded)
	fmt.Fprintln(s.out())

	answer, err := lib.SDPPrompt(s.input)
	if err != nil {
		return fmt.Errorf("reading remote SDP: %w", err)
	}

	if err := s.PeerConnection.SetRemoteDescription(answer); err != nil {
		return fmt.Errorf("setting remote description: %w", err)
	}

	<-s.done

	return nil
}

// createConnection initialises a new WebRTC PeerConnection with a STUN server.
func (s *Session) createConnection() error {
	config := webrtc.Configuration{
		ICEServers: []webrtc.ICEServer{
			{
				URLs: []string{"stun:stun.l.google.com:19302"},
			},
		},
	}

	newPeerConnection := webrtc.NewPeerConnection
	if s.NewPeerConnection != nil {
		newPeerConnection = s.NewPeerConnection
	}
	peerConnection, err := newPeerConnection(config)
	if err != nil {
		return err
	}

	s.PeerConnection = peerConnection
	return nil
}

// createTransferChannel opens a file, builds its metadata, creates the matching
// data channel, and wires the metadata/back-pressure callbacks.
func (s *Session) createTransferChannel(path string, i int) error {
	file, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("opening file %s: %w", path, err)
	}
	defer func() {
		if err != nil {
			_ = file.Close()
		}
	}()

	f, err := file.Stat()
	if err != nil {
		return fmt.Errorf("stat file %s: %w", path, err)
	}

	metadata := lib.Metadata{
		Name: f.Name(),
		Size: uint64(f.Size()),
	}

	label := fmt.Sprintf("file-%d", i)
	ordered := true
	dc, err := s.PeerConnection.CreateDataChannel(label, &webrtc.DataChannelInit{
		Ordered: &ordered,
	})
	if err != nil {
		return fmt.Errorf("creating data channel %s: %w", label, err)
	}

	doc := &lib.Document{
		Metadata: &metadata,
		File:     file,
		Packet:   make([]byte, 16*1024), // 16 KiB send buffer
		DC:       dc,
		DCdone:   make(chan struct{}, 1),
		DCclose:  make(chan struct{}, 1),
	}

	s.mu.Lock()
	s.ensureFileSignalsLocked(i)
	s.channels[i] = doc
	metadataSent := s.metadataSent[i]
	s.mu.Unlock()

	dc.OnOpen(func() {
		metaBytes, err := json.Marshal(metadata)
		if err != nil {
			log.Printf("encoding metadata for %q: %v", metadata.Name, err)
			s.close()
			return
		}
		if err := dc.SendText(string(metaBytes)); err != nil {
			log.Printf("sending metadata for %q: %v", metadata.Name, err)
			s.close()
			return
		}
		s.mu.Lock()
		if !doc.MetaDataDone {
			doc.MetaDataDone = true
			close(metadataSent)
		}
		s.mu.Unlock()
	})

	dc.SetBufferedAmountLowThreshold(s.bufferThreshold)
	dc.OnBufferedAmountLow(func() {
		select {
		case doc.DCdone <- struct{}{}:
		default:
		}
	})

	return nil
}
