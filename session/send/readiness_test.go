package send

import (
	"bytes"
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

func TestControlReadinessRequiresConsentAndValidSlot(t *testing.T) {
	s := NewSession(2)
	handle := s.handleControlMessage()

	for _, text := range []string{"ready:0", "ready:bad", "ready:2", "ready:+1"} {
		handle(webrtc.DataChannelMessage{Data: []byte(text), IsString: true})
	}
	select {
	case <-s.ready[0]:
		t.Fatal("premature or malformed readiness unlocked file 0")
	default:
	}

	handle(webrtc.DataChannelMessage{Data: []byte("yes"), IsString: true})
	if accepted := <-s.consent; !accepted {
		t.Fatal("yes consent was not accepted")
	}
	handle(webrtc.DataChannelMessage{Data: []byte("ready:1"), IsString: true})
	select {
	case <-s.ready[1]:
	default:
		t.Fatal("valid readiness did not unlock its file")
	}
	handle(webrtc.DataChannelMessage{Data: []byte("ready:1"), IsString: true})
	handle(webrtc.DataChannelMessage{Data: []byte("ready:0"), IsString: true})
	select {
	case <-s.ready[0]:
	default:
		t.Fatal("valid file 0 readiness was ignored")
	}
	if got, err := parseReadyIndex("ready:999999999999999999999999"); err == nil {
		t.Fatalf("overflowing readiness index parsed as %d", got)
	}
}

func TestBinaryControlMessagesCannotGrantConsentOrReadiness(t *testing.T) {
	s := NewSession(1)
	handle := s.handleControlMessage()

	for _, message := range []string{"1", "yes", "ready:0"} {
		handle(webrtc.DataChannelMessage{Data: []byte(message), IsString: false})
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.consentDone || s.consentAccepted {
		t.Fatal("binary control data changed consent state")
	}
	if s.readyReceived[0] {
		t.Fatal("binary control data marked a file ready")
	}
	select {
	case <-s.ready[0]:
		t.Fatal("binary control data unlocked file 0")
	default:
	}
	if len(s.consent) != 0 {
		t.Fatal("binary control data queued consent")
	}
}

func TestRejectedConsentDoesNotUnlockOrReadSource(t *testing.T) {
	sourcePath := filepath.Join(t.TempDir(), "rejected.bin")
	want := []byte("must remain unread")
	if err := os.WriteFile(sourcePath, want, 0o600); err != nil {
		t.Fatal(err)
	}
	source, err := os.Open(sourcePath)
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()

	s := NewSession(1)
	s.channels[0] = &lib.Document{File: source, Metadata: &lib.Metadata{Size: uint64(len(want))}}
	handle := s.handleControlMessage()
	handle(webrtc.DataChannelMessage{Data: []byte("no"), IsString: true})
	if accepted := <-s.consent; accepted {
		t.Fatal("rejection was reported as acceptance")
	}
	handle(webrtc.DataChannelMessage{Data: []byte("ready:0"), IsString: true})

	if s.readyReceived[0] {
		t.Fatal("readiness unlocked a rejected file")
	}
	select {
	case <-s.ready[0]:
		t.Fatal("rejected file readiness channel was closed")
	default:
	}

	// sendFile must return at the consent gate without touching the source.
	s.sendFile(nil, 0)
	position, err := source.Seek(0, io.SeekCurrent)
	if err != nil {
		t.Fatal(err)
	}
	if position != 0 {
		t.Fatalf("rejected source advanced to byte %d", position)
	}
}

func TestWaitForFileReadyUnblocksOnClose(t *testing.T) {
	s := NewSession(1)
	s.channels[0] = &lib.Document{}
	s.handleControlMessage()(webrtc.DataChannelMessage{Data: []byte("yes"), IsString: true})
	<-s.consent
	s.mu.Lock()
	s.ensureFileSignalsLocked(0)
	s.mu.Unlock()
	close(s.metadataSent[0])

	entered := make(chan struct{})
	s.beforeReadyWait = func(index int) {
		if index == 0 {
			close(entered)
		}
	}
	result := make(chan error, 1)
	go func() {
		_, err := s.waitForFileReady(0)
		result <- err
	}()
	<-entered
	s.close()
	select {
	case err := <-result:
		if err == nil {
			t.Fatal("closed session released a file as ready")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("readiness wait did not unblock after close")
	}
}

func TestWaitForFileReadyUnblocksOnCloseWhileMetadataPending(t *testing.T) {
	s := NewSession(1)
	s.channels[0] = &lib.Document{}
	s.handleControlMessage()(webrtc.DataChannelMessage{Data: []byte("yes"), IsString: true})
	<-s.consent
	s.mu.Lock()
	s.ensureFileSignalsLocked(0)
	metadataSent := s.metadataSent[0]
	s.mu.Unlock()

	entered := make(chan struct{})
	s.beforeMetadataWait = func(index int) {
		if index == 0 {
			close(entered)
		}
	}
	result := make(chan error, 1)
	go func() {
		_, err := s.waitForFileReady(0)
		result <- err
	}()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("readiness waiter did not reach metadata wait")
	}
	select {
	case <-metadataSent:
		t.Fatal("metadata unexpectedly marked as sent")
	default:
	}

	s.close()
	select {
	case err := <-result:
		if err == nil {
			t.Fatal("closed session released a file with metadata pending")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("metadata wait did not unblock after close")
	}
}

func TestPerFileReadinessLoopback(t *testing.T) {
	dir := t.TempDir()
	payloads := [][]byte{
		bytes.Repeat([]byte("first-file-"), 2400),
		bytes.Repeat([]byte("second-file-"), 1800),
		{},
	}
	paths := make([]string, len(payloads))
	for i, payload := range payloads {
		paths[i] = filepath.Join(dir, fmt.Sprintf("source-%d.bin", i))
		if err := os.WriteFile(paths[i], payload, 0o600); err != nil {
			t.Fatal(err)
		}
	}

	senderPC := newSendLoopbackPeer(t)
	receiverPC := newSendLoopbackPeer(t)
	t.Cleanup(func() {
		_ = senderPC.Close()
		_ = receiverPC.Close()
	})

	s := NewSession(len(paths))
	s.PeerConnection = senderPC
	waiters := make(chan int, len(paths))
	s.beforeReadyWait = func(index int) { waiters <- index }
	control, err := senderPC.CreateDataChannel("control", nil)
	if err != nil {
		t.Fatal(err)
	}
	s.dataChannel = control
	control.OnOpen(s.handleOpen())
	control.OnMessage(s.handleControlMessage())
	for i, path := range paths {
		if err := s.createTransferChannel(path, i); err != nil {
			t.Fatal(err)
		}
	}

	var remoteControl *webrtc.DataChannel
	var remoteControlMu sync.Mutex
	metadataSeen := make(chan int, len(paths))
	chunks := make([]chan []byte, len(paths))
	for i := range chunks {
		chunks[i] = make(chan []byte, 16)
	}
	emptySeen := make(chan int, 1)
	receiverPC.OnDataChannel(func(dc *webrtc.DataChannel) {
		if dc.Label() == "control" {
			remoteControlMu.Lock()
			remoteControl = dc
			remoteControlMu.Unlock()
			dc.OnMessage(func(msg webrtc.DataChannelMessage) {
				if _, err := strconv.Atoi(strings.TrimSpace(string(msg.Data))); err == nil {
					if err := dc.SendText("yes"); err != nil {
						t.Errorf("sending consent: %v", err)
					}
				}
			})
			return
		}
		index, err := strconv.Atoi(strings.TrimPrefix(dc.Label(), "file-"))
		if err != nil || index < 0 || index >= len(paths) {
			t.Errorf("unexpected data channel label %q", dc.Label())
			return
		}
		dc.OnMessage(func(msg webrtc.DataChannelMessage) {
			if msg.IsString {
				metadataSeen <- index
				return
			}
			if len(msg.Data) == 0 {
				emptySeen <- index
				return
			}
			copyOfData := append([]byte(nil), msg.Data...)
			chunks[index] <- copyOfData
		})
	})

	if err := exchangeLocalSDP(t, senderPC, receiverPC); err != nil {
		t.Fatal(err)
	}
	waitForIntSet(t, waiters, len(paths))
	waitForIntSet(t, metadataSeen, len(paths))
	for i, doc := range s.channels {
		position, err := doc.File.Seek(0, io.SeekCurrent)
		if err != nil {
			t.Fatal(err)
		}
		if position != 0 {
			t.Fatalf("file %d was read before its ready message: offset %d", i, position)
		}
	}

	remoteControlMu.Lock()
	readyControl := remoteControl
	remoteControlMu.Unlock()
	if readyControl == nil {
		t.Fatal("remote control channel was not opened")
	}
	for _, message := range []string{"ready:bad", "ready:99", "ready:+1"} {
		if err := readyControl.SendText(message); err != nil {
			t.Fatal(err)
		}
	}
	if err := readyControl.SendText("ready:0"); err != nil {
		t.Fatal(err)
	}
	if got := collectChunks(t, chunks[0], len(payloads[0])); !bytes.Equal(got, payloads[0]) {
		t.Fatalf("file 0 bytes differ: got %d bytes, want %d", len(got), len(payloads[0]))
	}
	position, err := s.channels[1].File.Seek(0, io.SeekCurrent)
	if err != nil {
		t.Fatal(err)
	}
	if position != 0 {
		t.Fatalf("file 1 was read when only file 0 was ready: offset %d", position)
	}
	select {
	case index := <-emptySeen:
		t.Fatalf("empty file %d was sent before its ready message", index)
	default:
	}

	if err := readyControl.SendText("ready:1"); err != nil {
		t.Fatal(err)
	}
	if got := collectChunks(t, chunks[1], len(payloads[1])); !bytes.Equal(got, payloads[1]) {
		t.Fatalf("file 1 bytes differ: got %d bytes, want %d", len(got), len(payloads[1]))
	}
	if err := readyControl.SendText("ready:2"); err != nil {
		t.Fatal(err)
	}
	select {
	case index := <-emptySeen:
		if index != 2 {
			t.Fatalf("empty frame arrived on file %d, want file 2", index)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("empty file did not send a binary frame after readiness")
	}
	select {
	case <-s.done:
	case <-time.After(5 * time.Second):
		t.Fatal("sender did not close after all files were sent")
	}
}

func exchangeLocalSDP(t *testing.T, offerer, answerer *webrtc.PeerConnection) error {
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

func newSendLoopbackPeer(t *testing.T) *webrtc.PeerConnection {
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

func waitForIntSet(t *testing.T, values <-chan int, count int) {
	t.Helper()
	seen := make(map[int]bool, count)
	for len(seen) < count {
		select {
		case value := <-values:
			seen[value] = true
		case <-time.After(8 * time.Second):
			t.Fatalf("timed out waiting for %d distinct file events; got %v", count, seen)
		}
	}
}

func collectChunks(t *testing.T, chunks <-chan []byte, size int) []byte {
	t.Helper()
	var result []byte
	for len(result) < size {
		select {
		case chunk := <-chunks:
			result = append(result, chunk...)
		case <-time.After(8 * time.Second):
			t.Fatalf("timed out receiving file: got %d of %d bytes", len(result), size)
		}
	}
	return result
}
