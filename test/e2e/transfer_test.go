// Package e2e runs a real sender session against a real receiver session in
// one process, wiring the manual SDP exchange through in-memory pipes and using
// loopback-only ICE so no external network is required.
package e2e

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/afsan7/beam/lib"
	"github.com/afsan7/beam/session/receive"
	"github.com/afsan7/beam/session/send"
	"github.com/pion/ice/v2"
	"github.com/pion/webrtc/v3"
)

const transferTimeout = 2 * time.Minute

// loopbackPeerConnection ignores the session's ICE servers and gathers only
// UDP4 loopback host candidates, so tests never contact a STUN server.
func loopbackPeerConnection(webrtc.Configuration) (*webrtc.PeerConnection, error) {
	settings := webrtc.SettingEngine{}
	settings.SetICEMulticastDNSMode(ice.MulticastDNSModeDisabled)
	settings.SetIncludeLoopbackCandidate(true)
	settings.SetNetworkTypes([]webrtc.NetworkType{webrtc.NetworkTypeUDP4})
	api := webrtc.NewAPI(webrtc.WithSettingEngine(settings))
	return api.NewPeerConnection(webrtc.Configuration{})
}

// sdpCapture is an io.Writer that forwards every complete output line that
// decodes as an encoded SDP blob. Status text and progress output are dropped.
type sdpCapture struct {
	mu   sync.Mutex
	buf  []byte
	sdps chan string
}

func newSDPCapture() *sdpCapture {
	return &sdpCapture{sdps: make(chan string, 1)}
}

func (c *sdpCapture) Write(p []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.buf = append(c.buf, p...)
	for {
		i := bytes.IndexByte(c.buf, '\n')
		if i < 0 {
			return len(p), nil
		}
		line := strings.TrimSpace(string(c.buf[:i]))
		c.buf = c.buf[i+1:]
		if line == "" {
			continue
		}
		var desc webrtc.SessionDescription
		if lib.Decode(line, &desc) == nil {
			select {
			case c.sdps <- line:
			default:
			}
		}
	}
}

func (c *sdpCapture) await(t testing.TB, who string) string {
	t.Helper()
	select {
	case sdp := <-c.sdps:
		return sdp
	case <-time.After(30 * time.Second):
		t.Fatalf("timed out waiting for %s SDP", who)
		return ""
	}
}

// transfer sends paths from a real sender session to a real receiver session
// that writes into outDir, accepting the transfer, and waits for both to exit.
func transfer(t testing.TB, paths []string, outDir string) {
	t.Helper()

	senderIn, senderInW := io.Pipe()
	receiverIn, receiverInW := io.Pipe()
	senderOut, receiverOut := newSDPCapture(), newSDPCapture()
	defer senderInW.Close()
	defer receiverInW.Close()

	sender := send.NewSession(len(paths), senderIn)
	sender.Output = senderOut
	sender.NewPeerConnection = loopbackPeerConnection

	receiver := receive.NewSession(outDir, receiverIn)
	receiver.Output = receiverOut
	receiver.NewPeerConnection = loopbackPeerConnection

	errs := make(chan error, 2)
	go func() { errs <- prefix("sender", sender.SetupConnection(paths)) }()
	go func() { errs <- prefix("receiver", receiver.SetupConnection()) }()

	offer := senderOut.await(t, "offer")
	// Writes to an io.Pipe block until read, so feed each peer asynchronously.
	// The receiver reads the offer, then its consent answer from the same stream.
	go func() { _, _ = io.WriteString(receiverInW, offer+"\ny\n") }()
	answer := receiverOut.await(t, "answer")
	go func() { _, _ = io.WriteString(senderInW, answer+"\n") }()

	deadline := time.After(transferTimeout)
	for range 2 {
		select {
		case err := <-errs:
			if err != nil {
				t.Fatal(err)
			}
		case <-deadline:
			t.Fatal("timed out waiting for sender and receiver to finish")
		}
	}
}

func prefix(who string, err error) error {
	if err != nil {
		return fmt.Errorf("%s: %w", who, err)
	}
	return nil
}

// writeRandomFile writes size pseudo-random bytes to path, seeded by seed.
func writeRandomFile(t testing.TB, path string, size int64, seed uint64) {
	t.Helper()
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	rng := rand.NewChaCha8([32]byte{byte(seed), byte(seed >> 8), byte(seed >> 16), byte(seed >> 24)})
	w := bufio.NewWriterSize(f, 1<<20)
	if _, err := io.CopyN(w, rng, size); err != nil {
		t.Fatal(err)
	}
	if err := w.Flush(); err != nil {
		t.Fatal(err)
	}
}

func fileDigest(t testing.TB, path string) [sha256.Size]byte {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		t.Fatal(err)
	}
	var sum [sha256.Size]byte
	copy(sum[:], h.Sum(nil))
	return sum
}

func assertSameFile(t testing.TB, want, got string) {
	t.Helper()
	if fileDigest(t, want) != fileDigest(t, got) {
		wi, _ := os.Stat(want)
		gi, _ := os.Stat(got)
		var ws, gs int64 = -1, -1
		if wi != nil {
			ws = wi.Size()
		}
		if gi != nil {
			gs = gi.Size()
		}
		t.Fatalf("%s differs from %s (sizes %d vs %d)", got, want, gs, ws)
	}
}

func TestTransferEndToEnd(t *testing.T) {
	src, out := t.TempDir(), t.TempDir()
	sizes := []int64{0, 1, 16 * 1024, 16*1024 + 7, 3 << 20}
	paths := make([]string, len(sizes))
	for i, size := range sizes {
		paths[i] = filepath.Join(src, fmt.Sprintf("file-%d.bin", i))
		writeRandomFile(t, paths[i], size, uint64(i+1))
	}

	transfer(t, paths, out)

	for _, path := range paths {
		assertSameFile(t, path, filepath.Join(out, filepath.Base(path)))
	}
}

// BenchmarkTransfer measures end-to-end loopback throughput through the real
// sender and receiver sessions. Run with -benchtime=1x; each iteration performs
// a full connection setup and transfer.
func BenchmarkTransfer(b *testing.B) {
	cases := []struct {
		name  string
		count int
		size  int64
	}{
		{"1GiB", 1, 1 << 30},
		{"1000x4KiB", 1000, 4 << 10},
	}
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			src := b.TempDir()
			paths := make([]string, tc.count)
			for i := range paths {
				paths[i] = filepath.Join(src, fmt.Sprintf("file-%d.bin", i))
				writeRandomFile(b, paths[i], tc.size, uint64(i+1))
			}
			b.SetBytes(int64(tc.count) * tc.size)
			b.ResetTimer()
			for range b.N {
				b.StopTimer()
				out := b.TempDir()
				b.StartTimer()
				transfer(b, paths, out)
			}
			b.StopTimer()
		})
	}
}
