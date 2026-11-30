package receive

import (
	"encoding/json"
	"fmt"
	"log"
	"strconv"

	"github.com/afsan7/beam/lib"
	"github.com/pion/webrtc/v3"
)

func (s *Session) handleState() {
	s.PeerConnection.OnICEConnectionStateChange(func(state webrtc.ICEConnectionState) {
		if state != webrtc.ICEConnectionStateClosed {
			fmt.Fprintf(s.out(), "\nIce Connection State has changed %s\n", state.String())
		}

		if state == webrtc.ICEConnectionStateFailed {
			s.close()
		}
	})
}

func (s *Session) handleIncomingChannel() func(*webrtc.DataChannel) {
	return func(dc *webrtc.DataChannel) {
		if dc.Label() == "control" {
			s.mu.Lock()
			if s.closing {
				s.mu.Unlock()
				_ = dc.Close()
				return
			}
			s.dataChannel = dc
			s.mu.Unlock()
			dc.OnMessage(s.handleControlMessage())
			return
		}

		index, err := channelIndex(dc.Label())
		if err != nil {
			log.Printf("rejecting data channel %q: %v", dc.Label(), err)
			return
		}

		if !s.ensureChannelSlot(index) {
			_ = dc.Close()
			return
		}

		s.mu.Lock()
		if s.closing || (s.expectedFiles >= 0 && index >= s.expectedFiles) {
			s.mu.Unlock()
			_ = dc.Close()
			return
		}
		doc := s.channels[index]
		if doc == nil {
			doc = &lib.Document{}
			s.channels[index] = doc
		}
		doc.DC = dc
		s.mu.Unlock()

		dc.OnMessage(s.handleFileMessage(index))
	}
}

func (s *Session) handleControlMessage() func(webrtc.DataChannelMessage) {
	return func(msg webrtc.DataChannelMessage) {
		if !msg.IsString {
			log.Printf("ignoring binary control message")
			return
		}
		count, err := strconv.Atoi(string(msg.Data))
		if err != nil {
			log.Printf("invalid control message %q: %v", string(msg.Data), err)
			return
		}
		if count < 0 {
			log.Printf("invalid file count %d", count)
			s.close()
			return
		}

		s.mu.Lock()
		if s.closing || s.expectedFiles >= 0 {
			s.mu.Unlock()
			log.Printf("ignoring duplicate file count %d", count)
			return
		}
		s.expectedFiles = count
		s.mu.Unlock()

		accepted, err := promptConsent(s.out(), s.input, count)
		if err != nil {
			log.Printf("reading transfer consent: %v", err)
			s.close()
			return
		}
		if accepted {
			s.mu.Lock()
			control := s.dataChannel
			if s.closing || control == nil {
				s.mu.Unlock()
				log.Printf("control channel unavailable while sending consent")
				s.close()
				return
			}

			if err := control.SendText("yes"); err != nil {
				s.mu.Unlock()
				log.Printf("sending consent: %v", err)
				s.close()
				return
			}
			s.accepted = true
			s.globalStartTime = lib.Start()
			s.mu.Unlock()

			if err := s.prepareKnownFiles(); err != nil {
				log.Printf("preparing files: %v", err)
				s.close()
				return
			}

			if count == 0 {
				s.close()
			}
			return
		}

		s.mu.Lock()
		control := s.dataChannel
		if control != nil && !s.closing {
			if err := control.SendText("no"); err != nil {
				log.Printf("sending rejection: %v", err)
			}
		}
		s.mu.Unlock()
		s.close()
	}
}

func (s *Session) handleFileMessage(index int) func(webrtc.DataChannelMessage) {
	return func(msg webrtc.DataChannelMessage) {
		if msg.IsString {
			var meta lib.Metadata
			if err := json.Unmarshal(msg.Data, &meta); err != nil {
				log.Printf("invalid metadata on file-%d: %v", index, err)
				return
			}

			if !s.ensureChannelSlot(index) {
				return
			}

			s.mu.Lock()
			if s.closing || (s.expectedFiles >= 0 && index >= s.expectedFiles) {
				s.mu.Unlock()
				log.Printf("ignoring metadata outside the accepted file slots on file-%d", index)
				return
			}
			doc := s.channels[index]
			if doc == nil {
				doc = &lib.Document{}
				s.channels[index] = doc
			}
			doc.Metadata = &meta
			doc.MetaDataDone = true
			accepted := s.accepted
			s.mu.Unlock()

			if accepted {
				if err := s.prepareFile(index); err != nil {
					log.Printf("preparing file-%d: %v", index, err)
					s.close()
				}
			}
			return
		}

		s.mu.Lock()
		if s.closing || index >= len(s.channels) || s.channels[index] == nil || !s.accepted || index >= len(s.completed) {
			s.mu.Unlock()
			return
		}

		doc := s.channels[index]
		file := doc.File
		name := doc.Name
		expected := doc.Size
		alreadyDone := s.completed[index]
		s.mu.Unlock()

		if alreadyDone || file == nil {
			return
		}

		n, err := file.Write(msg.Data)
		if err != nil {
			log.Printf("writing %q: %v", name, err)
			s.close()
			return
		}
		if n != len(msg.Data) {
			log.Printf("short write for %q", name)
			s.close()
			return
		}

		s.mu.Lock()
		s.received[index] += uint64(n)
		done := s.received[index] >= expected
		s.mu.Unlock()

		if done {
			s.markFileComplete(index)
		}
	}
}
