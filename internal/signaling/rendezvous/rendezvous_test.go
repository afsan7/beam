package rendezvous

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/afsan7/beam/internal/netconfig"
	"github.com/afsan7/beam/internal/protocol"
	"github.com/afsan7/beam/internal/transfer"
	"github.com/pion/webrtc/v4"
	"go.uber.org/goleak"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

func startServer(t *testing.T, opts ServerOptions) string {
	t.Helper()
	ts := httptest.NewServer(NewServer(opts))
	t.Cleanup(ts.Close)
	return ts.URL // http://... ; clients turn it into ws://
}

func testCtx(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func TestWords(t *testing.T) {
	seen := map[string]bool{}
	for _, w := range words {
		if seen[w] || len(w) < 3 || len(w) > 8 || strings.Trim(w, "abcdefghijklmnopqrstuvwxyz") != "" {
			t.Fatalf("bad or repeated word %q", w)
		}
		seen[w] = true
		for _, other := range words {
			if other != w && strings.HasPrefix(other, w) {
				t.Fatalf("%q is a prefix of %q", w, other)
			}
		}
	}
}

func TestParseCode(t *testing.T) {
	code, n, err := ParseCode("  7 Crossover-CLOCK ")
	if !errors.Is(err, ErrBadCode) {
		t.Fatalf("unknown word accepted: %q %d %v", code, n, err)
	}
	code, n, err = ParseCode(" 7  Anchor - BADGE ")
	if err != nil || code != "7-anchor-badge" || n != 7 {
		t.Fatalf("ParseCode = %q, %d, %v", code, n, err)
	}
	for _, bad := range []string{"", "7", "7-anchor", "x-anchor-badge", "0-anchor-badge", "07-anchor-badge", "7-anchor-badge-acid", "100000-anchor-badge"} {
		if _, _, err := ParseCode(bad); !errors.Is(err, ErrBadCode) {
			t.Errorf("ParseCode(%q) = %v", bad, err)
		}
	}
	for range 100 {
		c, err := newCode(42)
		if err != nil {
			t.Fatal(err)
		}
		if got, n, err := ParseCode(c); err != nil || got != c || n != 42 {
			t.Fatalf("round trip %q: %q %d %v", c, got, n, err)
		}
	}
}

func TestServerURL(t *testing.T) {
	cases := map[string]string{
		"beam.example.com":         "wss://beam.example.com",
		"https://beam.example.com": "wss://beam.example.com",
		"http://127.0.0.1:8080":    "ws://127.0.0.1:8080",
		"ws://h:1/x":               "ws://h:1/x",
		"myhost:8080":              "ws://myhost:8080",
		"myhost:443":               "wss://myhost:443",
		"[::1]:9000":               "ws://[::1]:9000",
	}
	for in, want := range cases {
		if got, err := ServerURL(in); err != nil || got != want {
			t.Errorf("ServerURL(%q) = %q, %v", in, got, err)
		}
	}
	for _, bad := range []string{"ftp://x", "://", "https://"} {
		if _, err := ServerURL(bad); err == nil {
			t.Errorf("ServerURL(%q) accepted", bad)
		}
	}
}

var (
	offer  = webrtc.SessionDescription{Type: webrtc.SDPTypeOffer, SDP: "v=0 offer"}
	answer = webrtc.SessionDescription{Type: webrtc.SDPTypeAnswer, SDP: "v=0 answer"}
)

func TestPairingExchangesDescriptions(t *testing.T) {
	addr := startServer(t, ServerOptions{})
	ctx := testCtx(t)
	host, err := Open(ctx, addr)
	if err != nil {
		t.Fatal(err)
	}
	defer host.Close()
	sent := make(chan error, 1)
	go func() { sent <- host.Send(ctx, offer) }()

	guest, err := Join(ctx, addr, strings.ToUpper(host.Code()))
	if err != nil {
		t.Fatal(err)
	}
	defer guest.Close()
	if err := <-sent; err != nil {
		t.Fatal(err)
	}
	if got, err := guest.Receive(ctx); err != nil || got != offer {
		t.Fatalf("guest got %+v, %v", got, err)
	}
	if err := guest.Send(ctx, answer); err != nil {
		t.Fatal(err)
	}
	if got, err := host.Receive(ctx); err != nil || got != answer {
		t.Fatalf("host got %+v, %v", got, err)
	}

	// Candidates trickle after the descriptions, in both directions.
	cands := []string{"candidate:1 1 udp 2130706431 127.0.0.1 9 typ host"}
	if err := host.SendCandidates(ctx, cands, false); err != nil {
		t.Fatal(err)
	}
	if err := host.SendCandidates(ctx, nil, true); err != nil {
		t.Fatal(err)
	}
	if got, last, err := guest.ReceiveCandidates(ctx); err != nil || last || !slices.Equal(got, cands) {
		t.Fatalf("guest got %q, %v, %v", got, last, err)
	}
	if got, last, err := guest.ReceiveCandidates(ctx); err != nil || !last || len(got) != 0 {
		t.Fatalf("guest got %q, %v, %v; want an empty last message", got, last, err)
	}
	if err := guest.SendCandidates(ctx, cands, true); err != nil {
		t.Fatal(err)
	}
	if got, last, err := host.ReceiveCandidates(ctx); err != nil || !last || !slices.Equal(got, cands) {
		t.Fatalf("host got %q, %v, %v", got, last, err)
	}

	// Each kind of message is refused where the other is expected.
	if err := host.SendCandidates(ctx, cands, false); err != nil {
		t.Fatal(err)
	}
	if _, err := guest.Receive(ctx); err == nil {
		t.Error("Receive accepted candidates as a description")
	}
	if err := guest.Send(ctx, answer); err != nil {
		t.Fatal(err)
	}
	if _, _, err := host.ReceiveCandidates(ctx); err == nil {
		t.Error("ReceiveCandidates accepted a description")
	}

	// A description from an older client (no format) is refused at once.
	old, _ := json.Marshal(answer)
	if err := guest.seal(ctx, old); err != nil {
		t.Fatal(err)
	}
	if _, err := host.Receive(ctx); !errors.Is(err, ErrIncompatible) {
		t.Errorf("old-style description: %v, want ErrIncompatible", err)
	}
}

func TestWrongCodeBurnsTheCode(t *testing.T) {
	addr := startServer(t, ServerOptions{})
	ctx := testCtx(t)
	host, err := Open(ctx, addr)
	if err != nil {
		t.Fatal(err)
	}
	defer host.Close()
	sent := make(chan error, 1)
	go func() { sent <- host.Send(ctx, offer) }()

	code, n, _ := ParseCode(host.Code())
	wrong := code
	for wrong == code {
		wrong, _ = newCode(n)
	}
	start := time.Now()
	if _, err := Join(ctx, addr, wrong); !errors.Is(err, ErrWrongCode) {
		t.Fatalf("wrong code: %v, want ErrWrongCode", err)
	}
	if d := time.Since(start); d > 5*time.Second {
		t.Fatalf("a wrong code took %v to be reported", d)
	}
	if err := <-sent; !errors.Is(err, ErrCodeBurned) {
		t.Fatalf("host after a wrong guess: %v, want ErrCodeBurned", err)
	}
	if _, err := Join(ctx, addr, code); !errors.Is(err, ErrWrongCode) {
		t.Fatalf("the right code after a wrong guess: %v, want ErrWrongCode", err)
	}
}

func TestUnknownCode(t *testing.T) {
	addr := startServer(t, ServerOptions{})
	if _, err := Join(testCtx(t), addr, "9-anchor-badge"); !errors.Is(err, ErrWrongCode) {
		t.Fatalf("unknown code: %v", err)
	}
}

func TestTamperingIsDetected(t *testing.T) {
	var relayed atomic.Int32
	addr := startServer(t, ServerOptions{relay: func(b []byte) []byte {
		// Leave the key exchange and confirmations alone; flip a bit in
		// the first real message.
		if relayed.Add(1) == 5 && len(b) > 0 {
			b = append([]byte(nil), b...)
			b[len(b)-1] ^= 1
		}
		return b
	}})
	ctx := testCtx(t)
	host, err := Open(ctx, addr)
	if err != nil {
		t.Fatal(err)
	}
	defer host.Close()
	sent := make(chan error, 1)
	go func() { sent <- host.Send(ctx, offer) }()
	guest, err := Join(ctx, addr, host.Code())
	if err != nil {
		t.Fatal(err)
	}
	defer guest.Close()
	<-sent
	if _, err := guest.Receive(ctx); err == nil || !strings.Contains(err.Error(), "tampering") {
		t.Fatalf("tampered message accepted: %v", err)
	}
}

func TestCodeExpires(t *testing.T) {
	addr := startServer(t, ServerOptions{WaitTimeout: 200 * time.Millisecond})
	ctx := testCtx(t)
	host, err := Open(ctx, addr)
	if err != nil {
		t.Fatal(err)
	}
	defer host.Close()
	if err := host.Send(ctx, offer); err == nil || !strings.Contains(err.Error(), "expired") {
		t.Fatalf("expired code: %v", err)
	}
}

func TestRateLimit(t *testing.T) {
	addr := startServer(t, ServerOptions{PerMinute: 3})
	ctx := testCtx(t)
	for i := range 4 {
		h, err := Open(ctx, addr)
		if i < 3 {
			if err != nil {
				t.Fatalf("open %d: %v", i, err)
			}
			defer h.Close()
			continue
		}
		if err == nil {
			h.Close()
			t.Fatal("the fourth connection in a minute was allowed")
		}
	}
}

// TestTransferWithCode runs a real file transfer paired through the server.
func TestTransferWithCode(t *testing.T) {
	addr := startServer(t, ServerOptions{})
	ctx := testCtx(t)
	src := filepath.Join(t.TempDir(), "photo.jpg")
	if err := os.WriteFile(src, []byte(strings.Repeat("pixels", 100_000)), 0o644); err != nil {
		t.Fatal(err)
	}
	plan, err := transfer.PlanPaths([]string{src})
	if err != nil {
		t.Fatal(err)
	}
	host, err := Open(ctx, addr)
	if err != nil {
		t.Fatal(err)
	}
	defer host.Close()

	out := t.TempDir()
	errs := make(chan error, 2)
	go func() {
		_, err := transfer.NewSender(plan, transfer.SenderOptions{Options: transfer.Options{NewPeer: netconfig.Loopback(), Signaler: host}}).Run(ctx)
		errs <- err
	}()
	go func() {
		guest, err := Join(ctx, addr, host.Code())
		if err != nil {
			errs <- err
			return
		}
		defer guest.Close()
		_, err = transfer.NewReceiver(transfer.ReceiverOptions{
			Options: transfer.Options{NewPeer: netconfig.Loopback(), Signaler: guest},
			Dir:     out,
			Confirm: func(context.Context, protocol.Manifest) (bool, error) { return true, nil },
		}).Run(ctx)
		errs <- err
	}()
	for range 2 {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	got, _ := os.ReadFile(filepath.Join(out, "photo.jpg"))
	want, _ := os.ReadFile(src)
	if string(got) != string(want) {
		t.Fatal("received file differs")
	}
}

func TestNameplatesAreNotReusedSoon(t *testing.T) {
	s := NewServer(ServerOptions{})
	seen := map[int]bool{}
	for range 300 {
		rm := &room{guest: make(chan conn, 1), done: make(chan struct{})}
		n, err := s.allocate(rm)
		if err != nil {
			t.Fatal(err)
		}
		if seen[n] {
			t.Fatalf("nameplate %d was handed out again within the quarantine", n)
		}
		seen[n] = true
		s.release(n, rm)
	}
}

func TestCancelIsNotAWrongCode(t *testing.T) {
	addr := startServer(t, ServerOptions{})
	ctx := testCtx(t)
	host, err := Open(ctx, addr)
	if err != nil {
		t.Fatal(err)
	}
	defer host.Close()
	// The host never starts its handshake, so the receiver waits until its
	// context ends.
	short, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
	defer cancel()
	_, err = Join(short, addr, host.Code())
	if !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, ErrWrongCode) {
		t.Fatalf("cancelled join: %v, want the context's error", err)
	}
}

func TestConnectionCap(t *testing.T) {
	addr := startServer(t, ServerOptions{MaxConns: 1})
	ctx := testCtx(t)
	h, err := Open(ctx, addr)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	if h2, err := Open(ctx, addr); err == nil {
		h2.Close()
		t.Fatal("a connection over the cap was accepted")
	}
}

func TestClientKey(t *testing.T) {
	req := func(remote string, xff ...string) *http.Request {
		r := httptest.NewRequest("GET", "/", nil)
		r.RemoteAddr = remote
		for _, v := range xff {
			r.Header.Add("X-Forwarded-For", v)
		}
		return r
	}
	plain, proxied := NewServer(ServerOptions{}), NewServer(ServerOptions{TrustProxy: true})
	if a, b := plain.clientKey(req("[2001:db8::1]:5")), plain.clientKey(req("[2001:db8::ffff]:6")); a != b {
		t.Fatalf("one IPv6 /64 got two keys: %s %s", a, b)
	}
	if got := plain.clientKey(req("10.0.0.1:5", "1.2.3.4")); got != "10.0.0.1" {
		t.Fatalf("X-Forwarded-For trusted without TrustProxy: %s", got)
	}
	if got := proxied.clientKey(req("127.0.0.1:5", "6.6.6.6, 1.2.3.4")); got != "1.2.3.4" {
		t.Fatalf("proxied key = %s, want the proxy-added 1.2.3.4", got)
	}
	for _, xff := range []string{"1.2.3.4:51234", "1.2.3.4:999"} {
		if got := proxied.clientKey(req("127.0.0.1:5", xff)); got != "1.2.3.4" {
			t.Fatalf("X-Forwarded-For %q gave key %s", xff, got)
		}
	}
	if got := proxied.clientKey(req("127.0.0.1:5", "[2001:db8::1]:5")); got != "2001:db8::/64" {
		t.Fatalf("bracketed IPv6 gave key %s", got)
	}
	if got := proxied.clientKey(req("10.1.1.1:5", "unknown")); got != "xff:unknown" {
		t.Fatalf("unparsable X-Forwarded-For gave key %s", got)
	}
}

func TestQuarantineIsBoundedAndExpires(t *testing.T) {
	s := NewServer(ServerOptions{})
	for i := range maxRecent + 500 {
		rm := &room{guest: make(chan conn, 1), done: make(chan struct{})}
		n, err := s.allocate(rm)
		if err != nil {
			t.Fatalf("allocation %d: %v", i, err)
		}
		s.release(n, rm)
	}
	if len(s.recent) > maxRecent {
		t.Fatalf("%d nameplates held back, want at most %d", len(s.recent), maxRecent)
	}
	// Once the quarantine has passed, a quiet server hands out short codes
	// again.
	s.mu.Lock()
	s.expire(time.Now().Add(2 * quarantine))
	s.mu.Unlock()
	rm := &room{guest: make(chan conn, 1), done: make(chan struct{})}
	if n, _ := s.allocate(rm); n > 99 {
		t.Fatalf("quiet server gave nameplate %d", n)
	}
}

func TestRateLimiterIsNotResetByNewClients(t *testing.T) {
	s := NewServer(ServerOptions{PerMinute: 2})
	if !s.allow("victim") || !s.allow("victim") || s.allow("victim") {
		t.Fatal("unexpected allowance")
	}
	for i := range maxClients {
		s.allow(fmt.Sprintf("flood-%d", i))
	}
	if s.allow("victim") && s.allow("victim") && s.allow("victim") {
		t.Fatal("flooding the limiter gave a spent client a lasting fresh allowance")
	}
	if !s.allow("newcomer") {
		t.Fatal("a full limiter refused a new client")
	}
}

func TestJoinRacingExpiry(t *testing.T) {
	addr := startServer(t, ServerOptions{WaitTimeout: 150 * time.Millisecond})
	ctx := testCtx(t)
	for range 10 {
		host, err := Open(ctx, addr)
		if err != nil {
			t.Fatal(err)
		}
		sent := make(chan error, 1)
		go func() { sent <- host.Send(ctx, offer) }()
		time.Sleep(140 * time.Millisecond)
		guest, err := Join(ctx, addr, host.Code())
		switch {
		case err == nil:
			// Joined in time: the pairing must complete.
			if err := <-sent; err != nil {
				t.Fatalf("paired host: %v", err)
			}
			guest.Close()
		case errors.Is(err, ErrWrongCode):
			<-sent // expired first; the receiver was told why
		default:
			t.Fatalf("join at expiry: %v, want success or a clear code error", err)
		}
		host.Close()
	}
}
