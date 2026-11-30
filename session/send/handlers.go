package send

import (
	"fmt"
	"io"
	"log"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/afsan7/beam/lib"
	"github.com/pion/webrtc/v3"
	"github.com/vbauerster/mpb/v8"
	"github.com/vbauerster/mpb/v8/decor"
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

func (s *Session) waitForFileReady(index int) (*lib.Document, error) {
	s.mu.Lock()
	if s.closing {
		s.mu.Unlock()
		return nil, fmt.Errorf("session closed before file %d became ready", index)
	}
	if !s.consentAccepted {
		s.mu.Unlock()
		return nil, fmt.Errorf("file %d cannot be sent before consent", index)
	}
	if index < 0 || index >= len(s.channels) {
		s.mu.Unlock()
		return nil, fmt.Errorf("file index %d is out of range", index)
	}
	s.ensureFileSignalsLocked(index)
	doc := s.channels[index]
	metadataSent := s.metadataSent[index]
	ready := s.ready[index]
	s.mu.Unlock()

	if s.beforeMetadataWait != nil {
		s.beforeMetadataWait(index)
	}
	select {
	case <-metadataSent:
	case <-s.done:
		return nil, fmt.Errorf("session closed before metadata for file %d was sent", index)
	}
	if s.beforeReadyWait != nil {
		s.beforeReadyWait(index)
	}
	select {
	case <-ready:
	case <-s.done:
		return nil, fmt.Errorf("session closed before file %d became ready", index)
	}
	select {
	case <-s.done:
		return nil, fmt.Errorf("session closed before file %d could be sent", index)
	default:
	}

	return doc, nil
}

func (s *Session) waitForBufferedAmountDrain() {
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()

	for {
		if s.allBuffersDrained() {
			return
		}

		select {
		case <-s.done:
			return
		case <-ticker.C:
		}
	}
}

func (s *Session) allBuffersDrained() bool {
	s.mu.Lock()
	docs := append([]*lib.Document(nil), s.channels...)
	s.mu.Unlock()

	for _, doc := range docs {
		if doc == nil || doc.DC == nil {
			continue
		}
		if doc.DC.BufferedAmount() > 0 {
			return false
		}
	}

	return true
}

// handleOpen returns the callback invoked when the control data channel opens.
// It orchestrates the full send flow: announce file count -> wait for consent ->
// stream each file after its receiver-ready message -> shut down cleanly.
func (s *Session) handleOpen() func() {
	return func() {
		fmt.Fprintln(s.out(), "Control channel opened")

		if err := s.dataChannel.SendText(fmt.Sprintf("%d", len(s.channels))); err != nil {
			log.Printf("sending file count: %v", err)
			s.close()
			return
		}

		fmt.Fprintln(s.out(), "Waiting for receiver to accept the transfer...")

		var accepted bool
		select {
		case accepted = <-s.consent:
		case <-s.done:
			return
		}
		if !accepted {
			fmt.Fprintln(s.out(), "Receiver denied the transfer.")
			s.close()
			return
		}

		progress := mpb.New(mpb.WithOutput(s.out()), mpb.WithRefreshRate(100*time.Millisecond))

		s.mu.Lock()
		s.globalStartTime = lib.Start()
		s.mu.Unlock()

		wg := &sync.WaitGroup{}
		wg.Add(len(s.channels))

		for i := range s.channels {
			go func(idx int) {
				defer wg.Done()
				s.sendFile(progress, idx)
			}(i)
		}

		wg.Wait()
		s.waitForBufferedAmountDrain()
		progress.Wait()

		s.mu.Lock()
		s.transferComplete = true
		s.mu.Unlock()

		s.close()
	}
}

// handleControlMessage processes consent and per-file readiness messages sent
// by the receiver on the ordered control channel.
func (s *Session) handleControlMessage() func(webrtc.DataChannelMessage) {
	return func(msg webrtc.DataChannelMessage) {
		if !msg.IsString {
			log.Printf("ignoring binary control message")
			return
		}
		text := strings.TrimSpace(string(msg.Data))

		if strings.HasPrefix(text, "ready:") {
			index, err := parseReadyIndex(text)
			if err != nil {
				log.Printf("ignoring malformed readiness message %q: %v", text, err)
				return
			}

			s.mu.Lock()
			if s.closing || !s.consentAccepted {
				s.mu.Unlock()
				log.Printf("ignoring premature readiness message %q", text)
				return
			}
			if index >= len(s.channels) {
				s.mu.Unlock()
				log.Printf("ignoring out-of-range readiness message %q", text)
				return
			}
			s.ensureFileSignalsLocked(index)
			if s.readyReceived[index] {
				s.mu.Unlock()
				log.Printf("ignoring duplicate readiness message %q", text)
				return
			}
			s.readyReceived[index] = true
			close(s.ready[index])
			s.mu.Unlock()
			return
		}

		s.mu.Lock()
		if s.closing || s.consentDone {
			s.mu.Unlock()
			log.Printf("ignoring duplicate control message %q", text)
			return
		}

		var accepted bool
		switch text {
		case "yes":
			accepted = true
		case "no":
			accepted = false
		default:
			s.mu.Unlock()
			log.Printf("unknown control message %q", text)
			return
		}

		s.consentDone = true
		s.consentAccepted = accepted
		s.mu.Unlock()

		select {
		case s.consent <- accepted:
		case <-s.done:
		}
	}
}

func parseReadyIndex(text string) (int, error) {
	if !strings.HasPrefix(text, "ready:") {
		return 0, fmt.Errorf("missing ready prefix")
	}
	digits := strings.TrimPrefix(text, "ready:")
	if digits == "" {
		return 0, fmt.Errorf("missing file index")
	}
	for _, r := range digits {
		if r < '0' || r > '9' {
			return 0, fmt.Errorf("file index must contain decimal digits")
		}
	}
	index, err := strconv.Atoi(digits)
	if err != nil {
		return 0, fmt.Errorf("invalid file index: %w", err)
	}
	return index, nil
}

// sendFile waits for the file's metadata and receiver readiness before it
// creates a progress reader or reads the source file.
func (s *Session) sendFile(progress *mpb.Progress, index int) {
	doc, err := s.waitForFileReady(index)
	if err != nil {
		return
	}
	if doc == nil || doc.File == nil || doc.DC == nil {
		log.Printf("file %d became ready without a source or data channel", index)
		s.close()
		return
	}
	doc.StartTime = time.Now().UnixMilli()
	bar := createProgressBar(progress, doc, s)
	proxyReader := bar.ProxyReader(doc.File)
	defer func() {
		if proxyReader != nil {
			_ = proxyReader.Close()
		}
		if !bar.Completed() {
			bar.Abort(false)
		}
	}()

	if doc.Size == 0 {
		if err := doc.DC.Send([]byte{}); err != nil {
			log.Printf("sending empty file frame on channel %d: %v", index, err)
			s.close()
			return
		}
		bar.EnableTriggerComplete()
		return
	}

	buf := make([]byte, 16*1024)

	for {
		n, readErr := proxyReader.Read(buf)
		if n > 0 {
			if err := doc.DC.Send(buf[:n]); err != nil {
				log.Printf("sending data on channel %d: %v", index, err)
				s.close()
				return
			}

			if doc.DC.BufferedAmount() > s.bufferThreshold {
				select {
				case <-doc.DCdone:
				case <-s.done:
					return
				}
			}
		}

		if readErr != nil {
			if readErr != io.EOF {
				log.Printf("reading file %d: %v", index, readErr)
				s.close()
			}
			return
		}
	}
}

// createProgressBar builds a styled mpb bar for a single file transfer.
func createProgressBar(p *mpb.Progress, doc *lib.Document, s *Session) *mpb.Bar {
	return p.AddBar(
		int64(doc.Size),
		mpb.BarFillerClearOnComplete(),
		mpb.PrependDecorators(
			decor.Name(fmt.Sprintf("Sending '%s'", doc.Name), decor.WCSyncSpaceR),
			decor.OnComplete(decor.Any(func(st decor.Statistics) string {
				stats, ok := s.PeerConnection.GetStats().GetDataChannelStats(doc.DC)
				if !ok {
					return fmt.Sprintf("% .2f", decor.SizeB1024(st.Current))
				}
				sent := int64(stats.BytesSent - doc.DC.BufferedAmount())
				if sent < 0 {
					sent = 0
				}
				return fmt.Sprintf("% .2f", decor.SizeB1024(sent))
			}, decor.WCSyncSpaceR), ""),
			decor.OnComplete(decor.Any(func(st decor.Statistics) string {
				duration := float64(time.Now().UnixMilli()-doc.StartTime) / 1000.0
				if duration <= 0 {
					return "0.00 MiB/s"
				}

				if s.PeerConnection.ICEConnectionState() == webrtc.ICEConnectionStateDisconnected {
					return "0.00 MiB/s"
				}

				amount := float64(st.Current) / 1048576.0
				return fmt.Sprintf("%.2f MiB/s", amount/duration)
			}, decor.WCSyncSpaceR), ""),
		),
		mpb.AppendDecorators(
			decor.OnComplete(decor.Percentage(decor.WC{W: 5}), "Done!"),
		),
	)
}

func (s *Session) close() {
	s.closeOnce.Do(func() {
		s.mu.Lock()
		s.closing = true
		docs := append([]*lib.Document(nil), s.channels...)
		control := s.dataChannel
		pc := s.PeerConnection
		start := s.globalStartTime
		complete := s.transferComplete
		s.mu.Unlock()

		for _, doc := range docs {
			if doc == nil {
				continue
			}
			if doc.File != nil {
				if err := doc.File.Close(); err != nil {
					log.Printf("error closing file %q: %v", doc.Name, err)
				}
			}
			if doc.DC != nil {
				if err := doc.DC.Close(); err != nil {
					log.Printf("error closing data channel %q: %v", doc.DC.Label(), err)
				}
			}
		}

		if control != nil {
			if err := control.Close(); err != nil {
				log.Printf("error closing control channel: %v", err)
			}
		}

		if pc != nil {
			if err := pc.Close(); err != nil {
				log.Printf("error closing peer connection: %v", err)
			}
		}

		if complete && start != 0 {
			var total uint64
			for _, doc := range docs {
				if doc != nil {
					total += doc.Size
				}
			}
			lib.FinalStat(s.out(), total, start)
		}

		fmt.Fprintln(s.out(), "Connection Closed!")
		close(s.done)
	})
}
