package rendezvous

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/pion/webrtc/v4"
)

const testMailbox = "0123456789abcdef0123456789abcdef"

var testSecret = bytes.Repeat([]byte{7}, 32)

type meetResult struct {
	ch      *Channel
	err     error
	waited  bool
	started time.Time
}

func meetAsync(ctx context.Context, addr, mailbox string, secret []byte, sending bool) <-chan meetResult {
	out := make(chan meetResult, 1)
	go func() {
		var r meetResult
		r.ch, r.err = Meet(ctx, addr, mailbox, secret, sending, func() { r.waited = true })
		out <- r
	}()
	return out
}

// waitForMeeting waits until a device is waiting at mailbox on s.
func waitForMeeting(t *testing.T, s *Server, mailbox string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		s.mu.Lock()
		ok := s.meeting[mailbox] != nil
		s.mu.Unlock()
		if ok {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("nobody started waiting at the mailbox")
}

func TestMeetPairsSavedDevices(t *testing.T) {
	s := NewServer(ServerOptions{})
	ts := httptest.NewServer(s)
	defer ts.Close()
	ctx := testCtx(t)

	first := meetAsync(ctx, ts.URL, testMailbox, testSecret, false)
	waitForMeeting(t, s, testMailbox)
	second := meetAsync(ctx, ts.URL, testMailbox, testSecret, true)
	a, b := <-first, <-second
	if a.err != nil || b.err != nil {
		t.Fatalf("meet: %v, %v", a.err, b.err)
	}
	defer a.ch.Close()
	defer b.ch.Close()
	if !a.waited || b.waited {
		t.Fatalf("waited = %v, %v; want only the first to wait", a.waited, b.waited)
	}
	// Either side can send first, whichever waited.
	desc := webrtc.SessionDescription{Type: webrtc.SDPTypeOffer, SDP: "v=0 test"}
	if err := b.ch.Send(ctx, desc); err != nil {
		t.Fatal(err)
	}
	if got, err := a.ch.Receive(ctx); err != nil || got.SDP != desc.SDP {
		t.Fatalf("Receive = %v, %v", got, err)
	}
	// The mailbox is free again once its session ends.
	a.ch.Close()
	b.ch.Close()
	again := meetAsync(ctx, ts.URL, testMailbox, testSecret, false)
	waitForMeeting(t, s, testMailbox)
	other := meetAsync(ctx, ts.URL, testMailbox, testSecret, true)
	c, d := <-again, <-other
	if c.err != nil || d.err != nil {
		t.Fatalf("second meeting: %v, %v", c.err, d.err)
	}
	c.ch.Close()
	d.ch.Close()
}

func TestMeetWithWrongSecret(t *testing.T) {
	s := NewServer(ServerOptions{})
	ts := httptest.NewServer(s)
	defer ts.Close()
	ctx := testCtx(t)

	first := meetAsync(ctx, ts.URL, testMailbox, testSecret, false)
	waitForMeeting(t, s, testMailbox)
	second := meetAsync(ctx, ts.URL, testMailbox, bytes.Repeat([]byte{8}, 32), true)
	for _, r := range []meetResult{<-first, <-second} {
		if !errors.Is(r.err, ErrNotPaired) {
			t.Errorf("meet with mismatched secrets = %v, want ErrNotPaired", r.err)
		}
	}
}

func TestMeetRejectsBadMailbox(t *testing.T) {
	url := startServer(t, ServerOptions{})
	ctx := testCtx(t)
	if _, err := Meet(ctx, url, "XYZ", testSecret, true, nil); err == nil {
		t.Fatal("bad mailbox accepted by the client")
	}
	// A raw request with a bad mailbox is refused by the server.
	ws, err := dial(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	defer ws.CloseNow()
	if err := send(ctx, ws, frame{Op: opMeet, Version: Version, Mailbox: strings.Repeat("Z", 32), Role: roleSend}); err != nil {
		t.Fatal(err)
	}
	var se *serverError
	if _, err := recv(ctx, ws); !errors.As(err, &se) || se.code != errRequest {
		t.Fatalf("server answer = %v", err)
	}
}

// remoteServer serves s as if every client were on another computer.
func remoteServer(t *testing.T, s *Server) string {
	t.Helper()
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.RemoteAddr = "192.0.2.10:4242"
		s.ServeHTTP(w, r)
	}))
	t.Cleanup(ts.Close)
	return ts.URL
}

func TestLocalHostsOnly(t *testing.T) {
	s := NewServer(ServerOptions{LocalHostsOnly: true})
	local := httptest.NewServer(s)
	defer local.Close()
	remote := remoteServer(t, s)
	ctx := testCtx(t)

	// Other computers can neither open codes nor wait at a mailbox...
	if _, err := Open(ctx, remote); err == nil {
		t.Fatal("a remote client opened a code")
	}
	if _, err := Meet(ctx, remote, testMailbox, testSecret, true, nil); !errors.Is(err, ErrNotWaiting) {
		t.Fatalf("remote meet with nobody waiting = %v, want ErrNotWaiting", err)
	}
	// ...but can join this computer's code and mailbox.
	host, err := Open(ctx, local.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer host.Close()
	joined := make(chan error, 1)
	go func() {
		ch, err := Join(ctx, remote, host.Code())
		if err == nil {
			ch.Close()
		}
		joined <- err
	}()
	if _, err := host.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-joined; err != nil {
		t.Fatal(err)
	}

	first := meetAsync(ctx, local.URL, testMailbox, testSecret, false)
	waitForMeeting(t, s, testMailbox)
	second := meetAsync(ctx, remote, testMailbox, testSecret, true)
	a, b := <-first, <-second
	if a.err != nil || b.err != nil {
		t.Fatalf("meet through a local server: %v, %v", a.err, b.err)
	}
	a.ch.Close()
	b.ch.Close()
}

func TestLoopback(t *testing.T) {
	for addr, want := range map[string]bool{
		"127.0.0.1:5": true, "[::1]:5": true, "[::ffff:127.0.0.1]:5": true,
		"192.168.1.2:5": false, "[fe80::1]:5": false, "": false, "garbage": false,
	} {
		if got := loopback(addr); got != want {
			t.Errorf("loopback(%q) = %v", addr, got)
		}
	}
}

func TestPairingSecretAndNames(t *testing.T) {
	l, err := Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	ctx := testCtx(t)
	host, err := Open(ctx, l.Addr())
	if err != nil {
		t.Fatal(err)
	}
	defer host.Close()

	type result struct {
		secret []byte
		name   string
		err    error
	}
	joined := make(chan result, 1)
	go func() {
		ch, err := Join(ctx, l.Addr(), host.Code())
		if err != nil {
			joined <- result{err: err}
			return
		}
		defer ch.Close()
		name, err := ch.ExchangeNames(ctx, "laptop")
		joined <- result{ch.PairingSecret(), name, err}
	}()
	ch, err := host.Wait(ctx)
	if err != nil {
		t.Fatal(err)
	}
	name, err := ch.ExchangeNames(ctx, "desktop")
	if err != nil {
		t.Fatal(err)
	}
	r := <-joined
	if r.err != nil {
		t.Fatal(r.err)
	}
	if name != "laptop" || r.name != "desktop" {
		t.Fatalf("names = %q, %q", name, r.name)
	}
	secret := ch.PairingSecret()
	if len(secret) != 32 || !bytes.Equal(secret, r.secret) {
		t.Fatal("the two sides derived different pairing secrets")
	}
	secret[0] ^= 1
	if bytes.Equal(secret, ch.PairingSecret()) {
		t.Fatal("PairingSecret returned its own slice")
	}
}

func TestExchangeNamesRejectsBadNames(t *testing.T) {
	url := startServer(t, ServerOptions{})
	ctx := testCtx(t)
	for _, bad := range []string{"", "tab\there", strings.Repeat("x", MaxDeviceName+1), "naïve"} {
		host, err := Open(ctx, url)
		if err != nil {
			t.Fatal(err)
		}
		errc := make(chan error, 1)
		go func() {
			ch, err := Join(ctx, url, host.Code())
			if err == nil {
				_, err = ch.ExchangeNames(ctx, bad)
				ch.Close()
			}
			errc <- err
		}()
		ch, err := host.Wait(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := ch.ExchangeNames(ctx, "ok"); err == nil {
			t.Errorf("name %q accepted", bad)
		}
		<-errc
		ch.Close()
		host.Close()
	}
}

func TestLocalCloseEndsWaitingClients(t *testing.T) {
	l, err := Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx := testCtx(t)
	host, err := Open(ctx, l.Addr())
	if err != nil {
		t.Fatal(err)
	}
	defer host.Close()
	waited := make(chan error, 1)
	go func() {
		_, err := host.Wait(ctx)
		waited <- err
	}()
	done := make(chan struct{})
	go func() { l.Close(); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Close did not return with a client waiting")
	}
	if err := <-waited; err == nil {
		t.Fatal("waiting host paired after the server closed")
	}
}

func TestMeetWaitExpires(t *testing.T) {
	url := startServer(t, ServerOptions{WaitTimeout: 100 * time.Millisecond})
	ctx := testCtx(t)
	waited := false
	if _, err := Meet(ctx, url, testMailbox, testSecret, false, func() { waited = true }); !errors.Is(err, ErrWaitExpired) || !waited {
		t.Fatalf("Meet = %v (waited %v), want ErrWaitExpired after waiting", err, waited)
	}
	// The mailbox is free again for the next wait (which pairs before the
	// short limit, as both sides arrive together).
	first := meetAsync(ctx, url, testMailbox, testSecret, false)
	second := meetAsync(ctx, url, testMailbox, testSecret, true)
	a, b := <-first, <-second
	if a.err != nil || b.err != nil {
		t.Fatalf("meeting after an expired wait: %v, %v", a.err, b.err)
	}
	a.ch.Close()
	b.ch.Close()
}

func TestMeetPairsOnlyOppositeRoles(t *testing.T) {
	s := NewServer(ServerOptions{})
	ts := httptest.NewServer(s)
	defer ts.Close()
	ctx := testCtx(t)
	first := meetAsync(ctx, ts.URL, testMailbox, testSecret, false)
	waitForMeeting(t, s, testMailbox)
	// A second receiver (say, an inbox and a receive --from at once) is
	// turned away rather than paired with the first.
	if _, err := Meet(ctx, ts.URL, testMailbox, testSecret, false, nil); !errors.Is(err, ErrBusy) {
		t.Fatalf("second receiver: %v, want ErrBusy", err)
	}
	second := meetAsync(ctx, ts.URL, testMailbox, testSecret, true)
	a, b := <-first, <-second
	if a.err != nil || b.err != nil {
		t.Fatalf("receiver and sender: %v, %v", a.err, b.err)
	}
	if err := a.ch.SendReady(ctx, false); err != nil {
		t.Fatal(err)
	}
	if err := b.ch.AwaitReady(ctx); !errors.Is(err, ErrBusy) {
		t.Fatalf("AwaitReady after a busy answer = %v", err)
	}
	a.ch.Close()
	b.ch.Close()
}

func TestConnLostMessage(t *testing.T) {
	const base = "lost the connection to the pairing server or the other side"
	for err, want := range map[error]string{
		fmt.Errorf("failed to get reader: failed to read frame header: %w", io.EOF):    base,
		websocket.CloseError{Code: websocket.StatusPolicyViolation, Reason: "too big"}: base + " (closed: too big)",
		websocket.CloseError{Code: websocket.StatusGoingAway}:                          base + " (closed with status 1001)",
		errors.New("failed to read: tls: bad record MAC"):                              base + " (tls: bad record MAC)",
	} {
		got := connLost{err}
		if got.Error() != want || !errors.Is(got, err) {
			t.Errorf("%v: %q", err, got.Error())
		}
	}
}
