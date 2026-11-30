package receive

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"

	"github.com/afsan7/beam/lib"
	"github.com/pion/webrtc/v3"
)

// SetupConnection runs the full manual-signaling flow for the receiver:
// read offer -> create answer -> print answer -> wait for transfer callbacks.
func (s *Session) SetupConnection() error {
	if err := s.createConnection(); err != nil {
		return fmt.Errorf("creating peer connection: %w", err)
	}

	s.handleState()
	s.PeerConnection.OnDataChannel(s.handleIncomingChannel())

	offer, err := lib.SDPPrompt(s.input)
	if err != nil {
		return fmt.Errorf("reading remote SDP offer: %w", err)
	}

	if err := s.PeerConnection.SetRemoteDescription(offer); err != nil {
		return fmt.Errorf("setting remote description: %w", err)
	}

	s.gatherDone = webrtc.GatheringCompletePromise(s.PeerConnection)

	answer, err := s.PeerConnection.CreateAnswer(nil)
	if err != nil {
		return fmt.Errorf("creating answer: %w", err)
	}

	if err := s.PeerConnection.SetLocalDescription(answer); err != nil {
		return fmt.Errorf("setting local description: %w", err)
	}

	<-s.gatherDone

	encoded, err := lib.Encode(*s.PeerConnection.LocalDescription())
	if err != nil {
		return fmt.Errorf("encoding SDP answer: %w", err)
	}

	fmt.Fprintln(s.out(), "Send this SDP answer back to the sender:")
	fmt.Fprintln(s.out(), encoded)
	fmt.Fprintln(s.out())

	<-s.done
	return nil
}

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
	pc, err := newPeerConnection(config)
	if err != nil {
		return err
	}

	s.PeerConnection = pc
	return nil
}

func (s *Session) ensureChannelSlot(index int) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing || index < 0 {
		return false
	}
	s.ensureChannelSlotLocked(index)
	return true
}

func (s *Session) ensureChannelSlotLocked(index int) {
	if index < len(s.channels) {
		return
	}

	growBy := index + 1 - len(s.channels)
	s.channels = append(s.channels, make([]*lib.Document, growBy)...)
	s.received = append(s.received, make([]uint64, growBy)...)
	s.completed = append(s.completed, make([]bool, growBy)...)
	s.readySent = append(s.readySent, make([]bool, growBy)...)
}

func channelIndex(label string) (int, error) {
	if !strings.HasPrefix(label, "file-") {
		return 0, fmt.Errorf("unexpected data channel label %q", label)
	}

	index, err := strconv.Atoi(strings.TrimPrefix(label, "file-"))
	if err != nil {
		return 0, fmt.Errorf("parsing data channel label %q: %w", label, err)
	}
	if index < 0 {
		return 0, fmt.Errorf("negative data channel index in %q", label)
	}

	return index, nil
}

func promptConsent(out io.Writer, reader *bufio.Reader, count int) (bool, error) {
	fmt.Fprintf(out, "%d file(s) incoming. Accept transfer? [y/N]: ", count)

	line, err := reader.ReadString('\n')
	if err != nil && !errors.Is(err, io.EOF) {
		return false, fmt.Errorf("read transfer consent: %w", err)
	}

	answer := strings.ToLower(strings.TrimSpace(line))
	return answer == "y" || answer == "yes", nil
}

func (s *Session) prepareKnownFiles() error {
	s.mu.Lock()
	if s.closing || !s.accepted {
		s.mu.Unlock()
		return nil
	}
	indices := make([]int, 0, len(s.channels))
	for i, doc := range s.channels {
		if i < s.expectedFiles && doc != nil && doc.MetaDataDone && (doc.File == nil || !s.readySent[i]) {
			indices = append(indices, i)
		}
	}
	s.mu.Unlock()

	for _, index := range indices {
		if err := s.prepareFile(index); err != nil {
			return err
		}
	}

	return nil
}

func (s *Session) prepareFile(index int) error {
	prepareMu, ok := s.preparationLock(index)
	if !ok {
		return fmt.Errorf("session closed before preparing channel %d", index)
	}
	prepareMu.Lock()
	defer prepareMu.Unlock()

	s.mu.Lock()
	if s.closing {
		s.mu.Unlock()
		return fmt.Errorf("session closed before preparing channel %d", index)
	}
	if !s.accepted {
		s.mu.Unlock()
		return fmt.Errorf("channel %d cannot be prepared before consent", index)
	}
	if s.expectedFiles < 0 || index >= s.expectedFiles || index >= len(s.channels) || s.channels[index] == nil {
		s.mu.Unlock()
		return fmt.Errorf("channel %d is not an accepted file slot", index)
	}

	doc := s.channels[index]
	if !doc.MetaDataDone || doc.Metadata == nil {
		s.mu.Unlock()
		return fmt.Errorf("metadata not ready for channel %d", index)
	}

	if doc.File != nil {
		if s.readySent[index] {
			s.mu.Unlock()
			return nil
		}
		control := s.dataChannel
		if control == nil {
			s.mu.Unlock()
			return fmt.Errorf("control channel unavailable while preparing channel %d", index)
		}
		if err := control.SendText(fmt.Sprintf("ready:%d", index)); err != nil {
			s.mu.Unlock()
			return fmt.Errorf("sending readiness for channel %d: %w", index, err)
		}
		s.readySent[index] = true
		s.mu.Unlock()
		return nil
	}

	name := filepath.Base(doc.Name)
	if name == "." || name == string(filepath.Separator) || name == "" {
		name = fmt.Sprintf("file-%d.bin", index)
	}

	dir := s.downloadDir
	control := s.dataChannel
	if control == nil {
		s.mu.Unlock()
		return fmt.Errorf("control channel unavailable while preparing channel %d", index)
	}
	s.mu.Unlock()

	if s.beforePrepareFile != nil {
		s.beforePrepareFile(index)
	}
	s.mu.Lock()
	if s.closing || !s.accepted {
		s.mu.Unlock()
		return fmt.Errorf("session closed before preparing channel %d", index)
	}
	s.mu.Unlock()

	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("creating download dir: %w", err)
	}

	path, err := uniqueDestinationPath(dir, name)
	if err != nil {
		return err
	}

	file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return fmt.Errorf("creating output file %s: %w", path, err)
	}

	s.mu.Lock()
	if s.closing || !s.accepted || index >= len(s.channels) || s.channels[index] != doc || doc.File != nil {
		s.mu.Unlock()
		_ = file.Close()
		return nil
	}

	doc.File = file
	if err := control.SendText(fmt.Sprintf("ready:%d", index)); err != nil {
		s.mu.Unlock()
		return fmt.Errorf("sending readiness for channel %d: %w", index, err)
	}
	s.readySent[index] = true
	s.mu.Unlock()

	return nil
}

func (s *Session) preparationLock(index int) (*sync.Mutex, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing || index < 0 {
		return nil, false
	}
	if s.prepareMu == nil {
		s.prepareMu = make(map[int]*sync.Mutex)
	}
	lock := s.prepareMu[index]
	if lock == nil {
		lock = &sync.Mutex{}
		s.prepareMu[index] = lock
	}
	return lock, true
}

func uniqueDestinationPath(dir, name string) (string, error) {
	candidate := filepath.Join(dir, name)
	if _, err := os.Stat(candidate); errors.Is(err, os.ErrNotExist) {
		return candidate, nil
	} else if err != nil {
		return "", err
	}

	ext := filepath.Ext(name)
	base := strings.TrimSuffix(name, ext)

	for i := 1; ; i++ {
		candidate = filepath.Join(dir, fmt.Sprintf("%s-%d%s", base, i, ext))
		if _, err := os.Stat(candidate); errors.Is(err, os.ErrNotExist) {
			return candidate, nil
		} else if err != nil {
			return "", err
		}
	}
}

func (s *Session) markFileComplete(index int) {
	s.mu.Lock()
	if index >= len(s.completed) || s.completed[index] {
		s.mu.Unlock()
		return
	}

	s.completed[index] = true

	completedCount := 0
	for i := 0; i < s.expectedFiles && i < len(s.completed); i++ {
		if s.completed[i] {
			completedCount++
		}
	}

	done := s.accepted && s.expectedFiles >= 0 && completedCount == s.expectedFiles
	s.mu.Unlock()

	if done {
		s.close()
	}
}

func (s *Session) close() {
	s.closeOnce.Do(func() {
		s.mu.Lock()
		s.closing = true
		docs := append([]*lib.Document(nil), s.channels...)
		control := s.dataChannel
		pc := s.PeerConnection
		accepted := s.accepted
		start := s.globalStartTime

		var total uint64
		for _, n := range s.received {
			total += n
		}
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

		if accepted && start != 0 {
			lib.FinalStat(s.out(), total, start)
		}

		close(s.done)
	})
}
