package receive

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/afsan7/beam/lib"
	"github.com/pion/ice/v2"
	"github.com/pion/webrtc/v3"
)

func TestMetadataBeforeConsentDoesNotPrepareFile(t *testing.T) {
	s := NewSession(t.TempDir())
	s.expectedFiles = 1
	if !s.ensureChannelSlot(0) {
		t.Fatal("could not create expected channel slot")
	}
	metadata, err := json.Marshal(lib.Metadata{Name: "incoming.bin", Size: 4})
	if err != nil {
		t.Fatal(err)
	}
	s.handleFileMessage(0)(webrtc.DataChannelMessage{Data: metadata, IsString: true})

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.accepted {
		t.Fatal("metadata implicitly accepted the transfer")
	}
	if s.channels[0].File != nil {
		t.Fatal("destination was prepared before consent")
	}
	if s.readySent[0] {
		t.Fatal("receiver marked the file ready before consent")
	}
}

func TestBinaryControlMessagesCannotSetFileCountOrConsent(t *testing.T) {
	s := NewSession(t.TempDir())
	handle := s.handleControlMessage()

	for _, message := range []string{"1", "yes", "ready:0"} {
		handle(webrtc.DataChannelMessage{Data: []byte(message), IsString: false})
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.expectedFiles != -1 || s.accepted {
		t.Fatalf("binary control data changed file count or consent: count=%d accepted=%v", s.expectedFiles, s.accepted)
	}
	if len(s.channels) != 0 || len(s.readySent) != 0 {
		t.Fatal("binary control data allocated or advertised a file slot")
	}
	select {
	case <-s.done:
		t.Fatal("binary control data closed the session")
	default:
	}
}

func TestRejectedConsentDoesNotPrepareOrAdvertiseFile(t *testing.T) {
	downloadDir := t.TempDir()
	s := NewSession(downloadDir, strings.NewReader("no\n"))
	if !s.ensureChannelSlot(0) {
		t.Fatal("could not create expected channel slot")
	}
	metadata, err := json.Marshal(lib.Metadata{Name: "rejected.bin", Size: 4})
	if err != nil {
		t.Fatal(err)
	}
	s.handleFileMessage(0)(webrtc.DataChannelMessage{Data: metadata, IsString: true})
	s.handleControlMessage()(webrtc.DataChannelMessage{Data: []byte("1"), IsString: true})

	select {
	case <-s.done:
	case <-time.After(3 * time.Second):
		t.Fatal("rejected session did not close")
	}
	if _, err := os.Stat(filepath.Join(downloadDir, "rejected.bin")); !os.IsNotExist(err) {
		t.Fatalf("rejection prepared a destination, stat error = %v", err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.accepted || s.readySent[0] || s.channels[0].File != nil {
		t.Fatal("rejection accepted or prepared the file")
	}
}

func TestReceiverReadinessLoopbackDelayedPreparationAndEmptyFile(t *testing.T) {
	downloadDir := t.TempDir()
	payload := bytes.Repeat([]byte("receiver-ready-payload-"), 1100)
	metadata := []lib.Metadata{
		{Name: "payload.bin", Size: uint64(len(payload))},
		{Name: "empty.bin", Size: 0},
	}

	prepEntered := make(chan struct{})
	prepRelease := make(chan struct{})
	var prepReleaseOnce sync.Once
	releasePrep := func() { prepReleaseOnce.Do(func() { close(prepRelease) }) }
	defer releasePrep()
	prepEntries := make(chan struct{}, 2)
	var prepOnce sync.Once
	var sentMu sync.Mutex
	readyCounts := map[int]int{}
	s, _, controlMessages := newReceiverLoopback(
		t,
		downloadDir,
		strings.NewReader("yes\n"),
		metadata,
		func(s *Session) {
			s.beforePrepareFile = func(index int) {
				if index == 0 {
					prepEntries <- struct{}{}
					prepOnce.Do(func() { close(prepEntered) })
					<-prepRelease
				}
			}
		},
		true,
		func(text string, files []*webrtc.DataChannel) {
			if !strings.HasPrefix(text, "ready:") {
				return
			}
			index, err := strconv.Atoi(strings.TrimPrefix(text, "ready:"))
			if err != nil || index < 0 || index >= len(files) {
				return
			}
			sentMu.Lock()
			readyCounts[index]++
			sentMu.Unlock()
			if index == 0 {
				if err := files[0].Send(payload); err != nil {
					t.Errorf("sending payload after readiness: %v", err)
				}
			} else if index == 1 {
				if err := files[1].Send([]byte{}); err != nil {
					t.Errorf("sending empty frame after readiness: %v", err)
				}
			}
		},
	)

	// Consent is queued before the controlled sender publishes metadata. File 0
	// preparation then blocks at a deterministic barrier while file 1 can finish.
	awaitText(t, controlMessages, "yes")
	select {
	case <-prepEntered:
	case <-time.After(8 * time.Second):
		t.Fatal("file 0 preparation did not reach the delay barrier")
	}
	select {
	case <-prepEntries:
	case <-time.After(3 * time.Second):
		t.Fatal("first preparation did not register at the delay barrier")
	}
	awaitText(t, controlMessages, "ready:1")
	select {
	case <-s.done:
		t.Fatal("zero-size destination closed the session before its binary frame")
	default:
	}

	duplicateDone := make(chan error, 1)
	duplicateAttempt := make(chan struct{})
	go func() {
		close(duplicateAttempt)
		duplicateDone <- s.prepareFile(0)
	}()
	select {
	case <-duplicateAttempt:
	case <-time.After(3 * time.Second):
		t.Fatal("duplicate preparation did not start")
	}
	select {
	case <-prepEntries:
		t.Fatal("duplicate preparation reached file creation while the first preparation was blocked")
	case <-time.After(100 * time.Millisecond):
	}
	releasePrep()
	select {
	case err := <-duplicateDone:
		if err != nil {
			t.Fatalf("duplicate preparation failed: %v", err)
		}
	case <-time.After(8 * time.Second):
		t.Fatal("duplicate preparation did not finish after the first preparation")
	}
	select {
	case <-prepEntries:
		t.Fatal("duplicate preparation created a second destination after readiness")
	default:
	}
	awaitText(t, controlMessages, "ready:0")
	select {
	case <-s.done:
	case <-time.After(8 * time.Second):
		t.Fatal("receiver did not finish after all file bytes arrived")
	}

	for i := range metadata {
		path := filepath.Join(downloadDir, metadata[i].Name)
		got, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		want := payload
		if i == 1 {
			want = nil
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("file %d contents differ: got %d bytes, want %d", i, len(got), len(want))
		}
	}
	sentMu.Lock()
	defer sentMu.Unlock()
	if readyCounts[0] != 1 || readyCounts[1] != 1 {
		t.Fatalf("ready messages sent per file = %v, want one each", readyCounts)
	}
}

func TestReceiverEmptyFileWaitsForBinaryFrame(t *testing.T) {
	downloadDir := t.TempDir()
	metadata := []lib.Metadata{{Name: "only-empty.bin", Size: 0}}
	ready := make(chan *webrtc.DataChannel, 1)
	s, _, controlMessages := newReceiverLoopback(t, downloadDir, strings.NewReader("yes\n"), metadata, nil, true, func(text string, files []*webrtc.DataChannel) {
		if text == "ready:0" {
			ready <- files[0]
		}
	})

	awaitText(t, controlMessages, "yes")
	awaitText(t, controlMessages, "ready:0")
	var fileChannel *webrtc.DataChannel
	select {
	case fileChannel = <-ready:
	case <-time.After(3 * time.Second):
		t.Fatal("receiver did not publish the empty-file data channel")
	}

	// A duplicate prepare call serializes behind the initial preparation and
	// confirms it returned without completing a zero-size file by itself.
	if err := s.prepareFile(0); err != nil {
		t.Fatalf("synchronizing with initial empty-file preparation: %v", err)
	}
	select {
	case <-s.done:
		t.Fatal("receiver completed an empty file before receiving its binary frame")
	default:
	}
	if err := fileChannel.Send([]byte{}); err != nil {
		t.Fatalf("sending empty binary frame: %v", err)
	}
	select {
	case <-s.done:
	case <-time.After(8 * time.Second):
		t.Fatal("receiver did not complete after receiving the empty binary frame")
	}
	info, err := os.Stat(filepath.Join(downloadDir, "only-empty.bin"))
	if err != nil {
		t.Fatal(err)
	}
	if info.Size() != 0 {
		t.Fatalf("empty destination has size %d, want 0", info.Size())
	}
}

func TestReceiverMetadataBeforeConsentLoopback(t *testing.T) {
	downloadDir := t.TempDir()
	reader := &gatedConsentReader{entered: make(chan struct{}), release: make(chan struct{})}
	metadata := []lib.Metadata{{Name: "early.bin", Size: 5}}
	s, files, controlMessages := newReceiverLoopback(t, downloadDir, reader, metadata, nil, false, func(text string, files []*webrtc.DataChannel) {
		if text == "ready:0" {
			if err := files[0].Send([]byte("early")); err != nil {
				t.Errorf("sending file after readiness: %v", err)
			}
		}
	})

	select {
	case <-reader.entered:
	case <-time.After(8 * time.Second):
		t.Fatal("receiver did not prompt for consent")
	}
	if err := files[0].SendText(`{"name":"early.bin","size":5}`); err != nil {
		t.Fatal(err)
	}
	waitForReceiverMetadata(t, s, 0)
	s.mu.Lock()
	if s.accepted || s.channels[0].File != nil || s.readySent[0] {
		s.mu.Unlock()
		t.Fatal("metadata prepared or advertised a destination before consent")
	}
	s.mu.Unlock()
	select {
	case text := <-controlMessages:
		t.Fatalf("receiver sent control message %q before consent", text)
	default:
	}

	close(reader.release)
	awaitText(t, controlMessages, "yes")
	awaitText(t, controlMessages, "ready:0")
	select {
	case <-s.done:
	case <-time.After(8 * time.Second):
		t.Fatal("receiver did not complete after accepting and receiving the file")
	}
	got, err := os.ReadFile(filepath.Join(downloadDir, "early.bin"))
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "early" {
		t.Fatalf("received bytes %q, want %q", got, "early")
	}
}

func TestPreparationFailureDoesNotAdvertiseReady(t *testing.T) {
	root := t.TempDir()
	blocker := filepath.Join(root, "file")
	if err := os.WriteFile(blocker, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	downloadDir := filepath.Join(blocker, "child")
	metadata := []lib.Metadata{{Name: "cannot-create.bin", Size: 4}}
	s, _, controlMessages := newReceiverLoopback(t, downloadDir, strings.NewReader("yes\n"), metadata, nil, true, nil)

	awaitText(t, controlMessages, "yes")
	select {
	case <-s.done:
	case <-time.After(8 * time.Second):
		t.Fatal("receiver did not close after destination preparation failed")
	}
	for {
		select {
		case text := <-controlMessages:
			if strings.HasPrefix(text, "ready:") {
				t.Fatalf("receiver advertised readiness despite preparation failure: %q", text)
			}
		default:
			s.mu.Lock()
			defer s.mu.Unlock()
			if s.readySent[0] {
				t.Fatal("receiver marked failed file ready")
			}
			if s.channels[0] != nil && s.channels[0].File != nil {
				t.Fatal("receiver installed a destination after preparation failure")
			}
			return
		}
	}
}

func newReceiverLoopback(t *testing.T, downloadDir string, input io.Reader, metadata []lib.Metadata, configure func(*Session), sendMetadataAfterConsent bool, onControlMessage func(string, []*webrtc.DataChannel)) (*Session, []*webrtc.DataChannel, chan string) {
	t.Helper()
	receiverPC := newReceiveLoopbackPeer(t)
	senderPC := newReceiveLoopbackPeer(t)
	t.Cleanup(func() {
		_ = receiverPC.Close()
		_ = senderPC.Close()
	})

	s := NewSession(downloadDir, input)
	s.PeerConnection = receiverPC
	if configure != nil {
		configure(s)
	}
	receiverPC.OnDataChannel(s.handleIncomingChannel())
	control, err := senderPC.CreateDataChannel("control", nil)
	if err != nil {
		t.Fatal(err)
	}
	files := make([]*webrtc.DataChannel, len(metadata))
	fileOpen := make([]chan struct{}, len(metadata))
	for i := range metadata {
		fileOpen[i] = make(chan struct{})
		ordered := true
		files[i], err = senderPC.CreateDataChannel(fmt.Sprintf("file-%d", i), &webrtc.DataChannelInit{Ordered: &ordered})
		if err != nil {
			t.Fatal(err)
		}
		openSignal := fileOpen[i]
		files[i].OnOpen(func() { close(openSignal) })
	}
	control.OnOpen(func() {
		if err := control.SendText(strconv.Itoa(len(metadata))); err != nil {
			t.Errorf("sending file count: %v", err)
		}
	})
	controlMessages := make(chan string, 16)
	control.OnMessage(func(msg webrtc.DataChannelMessage) {
		text := string(msg.Data)
		controlMessages <- text
		if onControlMessage != nil {
			onControlMessage(text, files)
		}
		if text != "yes" || !sendMetadataAfterConsent {
			return
		}
		go func() {
			for i, file := range files {
				select {
				case <-fileOpen[i]:
				case <-time.After(8 * time.Second):
					t.Errorf("file channel %d did not open", i)
					return
				}
				encoded, err := json.Marshal(metadata[i])
				if err != nil {
					t.Errorf("encoding metadata: %v", err)
					return
				}
				if err := file.SendText(string(encoded)); err != nil {
					t.Errorf("sending metadata for file %d: %v", i, err)
					return
				}
			}
		}()
	})

	if err := exchangeReceiverLocalSDP(t, senderPC, receiverPC); err != nil {
		t.Fatal(err)
	}
	return s, files, controlMessages
}

func exchangeReceiverLocalSDP(t *testing.T, offerer, answerer *webrtc.PeerConnection) error {
	t.Helper()
	offer, err := offerer.CreateOffer(nil)
	if err != nil {
		return err
	}
	offerGathered := webrtc.GatheringCompletePromise(offerer)
	if err := offerer.SetLocalDescription(offer); err != nil {
		return err
	}
	select {
	case <-offerGathered:
	case <-time.After(8 * time.Second):
		return fmt.Errorf("timed out gathering local offer")
	}
	if err := answerer.SetRemoteDescription(*offerer.LocalDescription()); err != nil {
		return err
	}
	answer, err := answerer.CreateAnswer(nil)
	if err != nil {
		return err
	}
	answerGathered := webrtc.GatheringCompletePromise(answerer)
	if err := answerer.SetLocalDescription(answer); err != nil {
		return err
	}
	select {
	case <-answerGathered:
	case <-time.After(8 * time.Second):
		return fmt.Errorf("timed out gathering local answer")
	}
	return offerer.SetRemoteDescription(*answerer.LocalDescription())
}

func newReceiveLoopbackPeer(t *testing.T) *webrtc.PeerConnection {
	t.Helper()
	settings := webrtc.SettingEngine{}
	settings.SetICEMulticastDNSMode(ice.MulticastDNSModeDisabled)
	settings.SetIncludeLoopbackCandidate(true)
	settings.SetNetworkTypes([]webrtc.NetworkType{webrtc.NetworkTypeUDP4})
	api := webrtc.NewAPI(webrtc.WithSettingEngine(settings))
	peer, err := api.NewPeerConnection(webrtc.Configuration{})
	if err != nil {
		t.Fatal(err)
	}
	return peer
}

func awaitText(t *testing.T, messages <-chan string, wanted string) {
	t.Helper()
	deadline := time.NewTimer(8 * time.Second)
	defer deadline.Stop()
	for {
		select {
		case message := <-messages:
			if message == wanted {
				return
			}
		case <-deadline.C:
			t.Fatalf("timed out waiting for control message %q", wanted)
		}
	}
}

func waitForReceiverMetadata(t *testing.T, s *Session, index int) {
	t.Helper()
	deadline := time.NewTimer(8 * time.Second)
	defer deadline.Stop()
	for {
		s.mu.Lock()
		ready := index < len(s.channels) && s.channels[index] != nil && s.channels[index].MetaDataDone
		s.mu.Unlock()
		if ready {
			return
		}
		select {
		case <-deadline.C:
			t.Fatal("timed out waiting for metadata callback")
		default:
			time.Sleep(time.Millisecond)
		}
	}
}

type gatedConsentReader struct {
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (r *gatedConsentReader) Read(p []byte) (int, error) {
	r.once.Do(func() { close(r.entered) })
	<-r.release
	return copy(p, []byte("yes\n")), nil
}
