package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/afsan7/beam/internal/netconfig"
	"github.com/afsan7/beam/internal/signaling/manual"
	"github.com/afsan7/beam/internal/signaling/rendezvous"
	"github.com/pion/webrtc/v4"
)

const cliTimeout = 60 * time.Second

// codeWriter collects stdout and forwards each line that is a signaling code
// (plain mode) or carries one (JSON mode).
type codeWriter struct {
	mu    sync.Mutex
	all   bytes.Buffer
	buf   []byte
	codes chan string
}

func newCodeWriter() *codeWriter { return &codeWriter{codes: make(chan string, 4)} }

func (w *codeWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.all.Write(p)
	w.buf = append(w.buf, p...)
	for {
		i := bytes.IndexByte(w.buf, '\n')
		if i < 0 {
			return len(p), nil
		}
		line := strings.TrimSpace(string(w.buf[:i]))
		w.buf = w.buf[i+1:]
		var ev struct{ Event, Code string }
		if json.Unmarshal([]byte(line), &ev) == nil && ev.Code != "" {
			line = ev.Code
		}
		var desc webrtc.SessionDescription
		if manual.Decode(line, &desc) == nil {
			w.codes <- line
		}
	}
}

func (w *codeWriter) String() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.all.String()
}

func (w *codeWriter) next(t *testing.T) string {
	t.Helper()
	select {
	case c := <-w.codes:
		return c
	case <-time.After(cliTimeout):
		t.Fatal("timed out waiting for a signaling code")
		return ""
	}
}

type cliRun struct {
	code           int
	stdout, stderr string
}

// runCLIPair runs "beam send" and "beam receive" in-process, pasting each
// side's code into the other. receiverInput follows the pasted offer.
func runCLIPair(t *testing.T, ctx context.Context, sendArgs, recvArgs []string, receiverInput string) (cliRun, cliRun) {
	t.Helper()
	sIn, sInW := io.Pipe()
	rIn, rInW := io.Pipe()
	t.Cleanup(func() { sInW.Close(); rInW.Close() })
	sOut, rOut := newCodeWriter(), newCodeWriter()
	var sErr, rErr syncBuffer
	sEnv := &env{stdin: sIn, stdout: sOut, stderr: &sErr, newPeer: netconfig.Loopback()}
	rEnv := &env{stdin: rIn, stdout: rOut, stderr: &rErr, newPeer: netconfig.Loopback()}

	var sres, rres cliRun
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); sres.code = sEnv.run(ctx, append([]string{"send", "--manual"}, sendArgs...)) }()
	go func() {
		defer wg.Done()
		rres.code = rEnv.run(ctx, append([]string{"receive", "--manual"}, recvArgs...))
	}()

	offer := sOut.next(t)
	go func() { _, _ = io.WriteString(rInW, offer+"\n\n"+receiverInput) }() // stray Enter after the paste
	answer := rOut.next(t)
	go func() { _, _ = io.WriteString(sInW, answer+"\n") }()

	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(cliTimeout):
		t.Fatalf("CLI pair did not finish\nsender stderr:\n%s\nreceiver stderr:\n%s", sErr.String(), rErr.String())
	}
	sres.stdout, sres.stderr = sOut.String(), sErr.String()
	rres.stdout, rres.stderr = rOut.String(), rErr.String()
	return sres, rres
}

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.String()
}

func writeSource(t *testing.T, name, content string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestCLISendReceive(t *testing.T) {
	src := writeSource(t, "hello.txt", "hello, beam")
	out := t.TempDir()
	s, r := runCLIPair(t, context.Background(), []string{src}, []string{"--out", out}, "y\n")
	if s.code != exitOK || r.code != exitOK {
		t.Fatalf("exit codes: send %d, receive %d\nsend stderr:\n%s\nreceive stderr:\n%s", s.code, r.code, s.stderr, r.stderr)
	}
	got, err := os.ReadFile(filepath.Join(out, "hello.txt"))
	if err != nil || string(got) != "hello, beam" {
		t.Fatalf("received %q, %v", got, err)
	}
	// stdout carries only the signaling code; everything else is on stderr.
	for _, run := range []cliRun{s, r} {
		if lines := strings.Split(strings.TrimSpace(run.stdout), "\n"); len(lines) != 1 {
			t.Fatalf("stdout has %d lines, want only the code:\n%s", len(lines), run.stdout)
		}
	}
	if !strings.Contains(r.stderr, "Incoming: 1 file") || !strings.Contains(r.stderr, "hello.txt") {
		t.Fatalf("consent prompt did not describe the manifest:\n%s", r.stderr)
	}
	if !strings.Contains(s.stderr, "Sent 1 file") || !strings.Contains(r.stderr, "Received 1 file") {
		t.Fatalf("missing summaries:\nsend:\n%s\nreceive:\n%s", s.stderr, r.stderr)
	}
}

func TestCLIDecline(t *testing.T) {
	src := writeSource(t, "a.txt", "x")
	out := t.TempDir()
	s, r := runCLIPair(t, context.Background(), []string{src}, []string{"-o", out}, "n\n")
	if s.code != exitDeclined || r.code != exitDeclined {
		t.Fatalf("exit codes: send %d, receive %d; want %d", s.code, r.code, exitDeclined)
	}
	if entries, _ := os.ReadDir(out); len(entries) != 0 {
		t.Fatalf("declined transfer left %d entries in the output directory", len(entries))
	}
}

func TestCLIJSON(t *testing.T) {
	src := writeSource(t, "data.bin", strings.Repeat("z", 100_000))
	out := t.TempDir()
	s, r := runCLIPair(t, context.Background(), []string{"--json", src}, []string{"--json", "--yes", "--out", out}, "")
	if s.code != exitOK || r.code != exitOK {
		t.Fatalf("exit codes: send %d, receive %d\n%s\n%s", s.code, r.code, s.stderr, r.stderr)
	}
	for name, run := range map[string]cliRun{"send": s, "receive": r} {
		var events []string
		sc := bufio.NewScanner(strings.NewReader(run.stdout))
		sc.Buffer(nil, 1<<21)
		for sc.Scan() {
			var ev struct{ Event string }
			if err := json.Unmarshal(sc.Bytes(), &ev); err != nil {
				t.Fatalf("%s stdout has a non-JSON line %q", name, sc.Text())
			}
			events = append(events, ev.Event)
		}
		joined := strings.Join(events, ",")
		if !strings.Contains(joined, "start") || !strings.Contains(joined, "file") || !strings.HasSuffix(joined, "done") {
			t.Fatalf("%s events = %v", name, events)
		}
	}
}

func TestCLIInterruptDuringConsent(t *testing.T) {
	src := writeSource(t, "a.txt", "x")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sIn, sInW := io.Pipe()
	rIn, rInW := io.Pipe()
	defer sInW.Close()
	defer rInW.Close()
	sOut, rOut := newCodeWriter(), newCodeWriter()
	var sErr, rErr syncBuffer
	sEnv := &env{stdin: sIn, stdout: sOut, stderr: &sErr, newPeer: netconfig.Loopback()}
	rEnv := &env{stdin: rIn, stdout: rOut, stderr: &rErr, newPeer: netconfig.Loopback()}
	codes := make(chan int, 2)
	go func() { codes <- sEnv.run(context.Background(), []string{"send", "--manual", src}) }()
	go func() { codes <- rEnv.run(ctx, []string{"receive", "--out", t.TempDir()}) }()
	offer := sOut.next(t)
	go func() { _, _ = io.WriteString(rInW, offer+"\n") }()
	answer := rOut.next(t)
	go func() { _, _ = io.WriteString(sInW, answer+"\n") }()

	deadline := time.Now().Add(cliTimeout)
	for !strings.Contains(rErr.String(), "Accept?") {
		if time.Now().After(deadline) {
			t.Fatalf("receiver never prompted:\n%s", rErr.String())
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	got := map[int]bool{}
	for range 2 {
		select {
		case c := <-codes:
			got[c] = true
		case <-time.After(cliTimeout):
			t.Fatal("CLI did not exit after interrupt")
		}
	}
	if !got[exitInterrupted] || !got[exitFailure] {
		t.Fatalf("exit codes %v, want receiver %d and sender %d", got, exitInterrupted, exitFailure)
	}
	if !strings.Contains(sErr.String(), "cancelled") {
		t.Fatalf("sender did not report the receiver's cancellation:\n%s", sErr.String())
	}
}

func TestCLIUsageErrors(t *testing.T) {
	dir := t.TempDir()
	file := writeSource(t, "f", "x")
	cases := [][]string{
		{},
		{"bogus"},
		{"send"},
		{"send", filepath.Join(dir, "missing")},
		{"send", "--parallel", "0", file},
		{"send", "--nope", file},
		{"receive", "extra"},
		{"receive", "--out", file},
		{"send", "--connect-timeout", "0", file},
		{"send", "--idle-timeout", "-1s", file},
		{"receive", "--connect-timeout", "0s", "--out", dir},
		{"receive", "--idle-timeout", "0", "--out", dir},
	}
	for _, args := range cases {
		var stderr bytes.Buffer
		e := &env{stdin: strings.NewReader(""), stdout: io.Discard, stderr: &stderr}
		if code := e.run(context.Background(), args); code != exitUsage {
			t.Errorf("beam %v exited %d, want %d; stderr:\n%s", args, code, exitUsage, stderr.String())
		}
	}
	var stdout bytes.Buffer
	e := &env{stdin: strings.NewReader(""), stdout: &stdout, stderr: io.Discard}
	if code := e.run(context.Background(), []string{"version"}); code != exitOK || !strings.HasPrefix(stdout.String(), "beam ") {
		t.Fatalf("version: %d %q", code, stdout.String())
	}
}

func TestParseInterspersed(t *testing.T) {
	cases := []struct {
		args, want []string
		yes        bool
	}{
		{[]string{"a", "-y", "b"}, []string{"a", "b"}, true},
		{[]string{"-y", "a"}, []string{"a"}, true},
		{[]string{"a", "--", "-y", "b"}, []string{"a", "-y", "b"}, false},
		{[]string{}, nil, false},
	}
	for _, tc := range cases {
		fs := flag.NewFlagSet("t", flag.ContinueOnError)
		yes := fs.Bool("y", false, "")
		got, err := parseInterspersed(fs, tc.args)
		if err != nil || fmt.Sprint(got) != fmt.Sprint(tc.want) || *yes != tc.yes {
			t.Errorf("parse %v = %v (y=%v), %v; want %v (y=%v)", tc.args, got, *yes, err, tc.want, tc.yes)
		}
	}
}

// TestBinarySignalHandling builds the real binary and checks that SIGINT while
// waiting for the receiver's reply exits promptly with status 130.
func TestBinarySignalHandling(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("uses SIGINT")
	}
	if testing.Short() {
		t.Skip("builds the binary")
	}
	bin := filepath.Join(t.TempDir(), "beam")
	build := exec.Command("go", "build", "-o", bin, ".")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}
	cmd := exec.Command(bin, "send", "--manual", "--no-stun", writeSource(t, "a", "x"))
	stdin, _ := cmd.StdinPipe()
	defer stdin.Close()
	stdout, _ := cmd.StdoutPipe()
	var stderr syncBuffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	line, err := bufio.NewReader(stdout).ReadString('\n')
	if err != nil {
		t.Fatalf("reading offer: %v\n%s", err, stderr.String())
	}
	var desc webrtc.SessionDescription
	if err := manual.Decode(strings.TrimSpace(line), &desc); err != nil || desc.Type != webrtc.SDPTypeOffer {
		t.Fatalf("stdout line is not an offer: %v", err)
	}
	if err := cmd.Process.Signal(syscall.SIGINT); err != nil {
		t.Fatal(err)
	}
	waited := make(chan error, 1)
	go func() { waited <- cmd.Wait() }()
	select {
	case <-waited:
	case <-time.After(10 * time.Second):
		_ = cmd.Process.Kill()
		t.Fatal("beam did not exit after SIGINT")
	}
	if code := cmd.ProcessState.ExitCode(); code != exitInterrupted {
		t.Fatalf("exit code %d, want %d\n%s", code, exitInterrupted, stderr.String())
	}
	if !strings.Contains(stderr.String(), "interrupted") {
		t.Fatalf("stderr does not mention the interrupt:\n%s", stderr.String())
	}
}

func TestCLISendFolder(t *testing.T) {
	src := t.TempDir()
	for rel, data := range map[string]string{"album/a.txt": "a", "album/sub/b.txt": "bb", "album/sub/c.txt": "ccc"} {
		p := filepath.Join(src, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(data), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	out := t.TempDir()
	s, r := runCLIPair(t, context.Background(), []string{filepath.Join(src, "album")}, []string{"--out", out}, "y\n")
	if s.code != exitOK || r.code != exitOK {
		t.Fatalf("exit codes: send %d, receive %d\n%s\n%s", s.code, r.code, s.stderr, r.stderr)
	}
	if !strings.Contains(r.stderr, "album/") || !strings.Contains(r.stderr, "3 files") {
		t.Fatalf("consent prompt does not summarize the folder:\n%s", r.stderr)
	}
	if data, err := os.ReadFile(filepath.Join(out, "album/sub/c.txt")); err != nil || string(data) != "ccc" {
		t.Fatalf("album/sub/c.txt = %q, %v", data, err)
	}
}

func TestCLIConfig(t *testing.T) {
	cfg := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(cfg, []byte(`{"turn":[{"url":"turn:relay.example:3478","username":"alice","password":"hunter2"}]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	var out, errOut bytes.Buffer
	e := &env{stdin: strings.NewReader(""), stdout: &out, stderr: &errOut, getenv: func(string) string { return "" }}
	if code := e.run(context.Background(), []string{"config", "--config", cfg, "--no-stun"}); code != exitOK {
		t.Fatalf("exit %d: %s", code, errOut.String())
	}
	got := out.String()
	if strings.Contains(got, "hunter2") || !strings.Contains(got, "turn:relay.example:3478 (user alice") || !strings.Contains(got, "STUN: off") {
		t.Fatalf("beam config output:\n%s", got)
	}

	bad := filepath.Join(t.TempDir(), "bad.json")
	_ = os.WriteFile(bad, []byte(`{"relay_only": true}`), 0o600)
	errOut.Reset()
	if code := e.run(context.Background(), []string{"send", "--config", bad, cfg}); code != exitUsage || !strings.Contains(errOut.String(), "relay-only mode needs a TURN server") {
		t.Fatalf("relay-only without TURN: exit %d\n%s", code, errOut.String())
	}
}

// TestMain keeps the CLI tests away from the developer's own config file and
// BEAM_* environment.
func TestMain(m *testing.M) {
	// The test binary stands in for beam when a test runs a shell script
	// that calls it (see TestBashCompletion).
	if os.Getenv("BEAM_TEST_AS_CLI") == "1" {
		os.Unsetenv("BEAM_TEST_AS_CLI")
		main()
	}
	home, err := os.MkdirTemp("", "beam-cli-test")
	if err != nil {
		panic(err)
	}
	for _, k := range []string{"HOME", "XDG_CONFIG_HOME", "AppData"} {
		os.Setenv(k, home)
	}
	for _, kv := range os.Environ() {
		if k, _, _ := strings.Cut(kv, "="); strings.HasPrefix(k, "BEAM_") {
			os.Unsetenv(k)
		}
	}
	code := m.Run()
	os.RemoveAll(home)
	os.Exit(code)
}

// startPairingServer runs `beam server` in-process on a free port and returns
// its address; the server stops when the test ends.
func startPairingServer(t *testing.T) string {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	var stderr syncBuffer
	done := make(chan int, 1)
	go func() {
		e := &env{stdin: strings.NewReader(""), stdout: io.Discard, stderr: &stderr}
		done <- e.run(ctx, []string{"server", "--listen", "127.0.0.1:0", "--quiet"})
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case code := <-done:
			if code != exitOK {
				t.Errorf("beam server exited %d:\n%s", code, stderr.String())
			}
		case <-time.After(10 * time.Second):
			t.Error("beam server did not stop")
		}
	})
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if _, rest, ok := strings.Cut(stderr.String(), "listening on "); ok {
			addr, _, _ := strings.Cut(rest, "\n")
			return "ws://" + addr
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("beam server did not start:\n%s", stderr.String())
	return ""
}

func TestCLIPairingCode(t *testing.T) {
	server := startPairingServer(t)
	src := writeSource(t, "paired.txt", "sent with a code")
	out := t.TempDir()

	codes := make(chan string, 1)
	sendOut := &lineWriter{lines: codes}
	var sendErr, recvErr syncBuffer
	sender := &env{stdin: strings.NewReader(""), stdout: sendOut, stderr: &sendErr, newPeer: netconfig.Loopback()}
	results := make(chan [2]int, 1)
	sendCode := make(chan int, 1)
	go func() { sendCode <- sender.run(context.Background(), []string{"send", "--server", server, src}) }()

	var code string
	select {
	case code = <-codes:
	case <-time.After(cliTimeout):
		t.Fatalf("no code printed:\n%s", sendErr.String())
	}
	if !strings.Contains(sendErr.String(), "beam receive "+code) {
		t.Fatalf("sender did not explain the code:\n%s", sendErr.String())
	}
	receiver := &env{stdin: strings.NewReader(""), stdout: io.Discard, stderr: &recvErr, newPeer: netconfig.Loopback()}
	recvCode := receiver.run(context.Background(), []string{"receive", "--server", server, "-y", "--out", out, code})
	select {
	case s := <-sendCode:
		results <- [2]int{s, recvCode}
	case <-time.After(cliTimeout):
		t.Fatal("sender did not finish")
	}
	if r := <-results; r != [2]int{exitOK, exitOK} {
		t.Fatalf("exit codes %v\nsender:\n%s\nreceiver:\n%s", r, sendErr.String(), recvErr.String())
	}
	if data, err := os.ReadFile(filepath.Join(out, "paired.txt")); err != nil || string(data) != "sent with a code" {
		t.Fatalf("paired.txt = %q, %v", data, err)
	}

	// The code is spent.
	var again syncBuffer
	e := &env{stdin: strings.NewReader(""), stdout: io.Discard, stderr: &again, newPeer: netconfig.Loopback()}
	if c := e.run(context.Background(), []string{"receive", "--server", server, "-y", "--out", out, code}); c != exitFailure || !strings.Contains(again.String(), "did not work") {
		t.Fatalf("reusing a code: exit %d\n%s", c, again.String())
	}
}

func TestCLIPairingUsageErrors(t *testing.T) {
	cases := [][]string{
		{"receive", "--server", "ws://x", "not-a-code"},      // bad code
		{"receive", "--server", "ftp://x", "7-anchor-badge"}, // bad server address
		{"receive", "--server", "ws://x", "7-anchor-badge", "extra"},
		{"server", "--tls-cert", "only-one"},
	}
	for _, args := range cases {
		var stderr bytes.Buffer
		e := &env{stdin: strings.NewReader(""), stdout: io.Discard, stderr: &stderr}
		if code := e.run(context.Background(), args); code != exitUsage {
			t.Errorf("beam %v exited %d, want %d:\n%s", args, code, exitUsage, stderr.String())
		}
	}
}

// lineWriter sends the first complete line written to it.
type lineWriter struct {
	mu    sync.Mutex
	buf   []byte
	lines chan string
	sent  bool
}

func (w *lineWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.buf = append(w.buf, p...)
	if i := bytes.IndexByte(w.buf, '\n'); i >= 0 && !w.sent {
		w.sent = true
		w.lines <- strings.TrimSpace(string(w.buf[:i]))
	}
	return len(p), nil
}

func TestStoppingServerEndsWaitingCodes(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var stderr syncBuffer
	done := make(chan int, 1)
	go func() {
		e := &env{stdin: strings.NewReader(""), stdout: io.Discard, stderr: &stderr}
		done <- e.run(ctx, []string{"server", "--listen", "127.0.0.1:0", "--quiet"})
	}()
	var addr string
	for deadline := time.Now().Add(10 * time.Second); addr == "" && time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		if _, rest, ok := strings.Cut(stderr.String(), "listening on "); ok {
			addr, _, _ = strings.Cut(rest, "\n")
		}
	}
	host, err := rendezvous.Open(context.Background(), "ws://"+addr)
	if err != nil {
		t.Fatal(err)
	}
	defer host.Close()
	waiting := make(chan error, 1)
	go func() {
		waiting <- host.Send(context.Background(), webrtc.SessionDescription{Type: webrtc.SDPTypeOffer, SDP: "x"})
	}()

	cancel()
	select {
	case err := <-waiting:
		if err == nil {
			t.Fatal("a waiting code succeeded after the server stopped")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("stopping the server left a waiting code hanging")
	}
	if code := <-done; code != exitOK {
		t.Fatalf("beam server exited %d", code)
	}
}

func TestCLIPairingFailuresInJSON(t *testing.T) {
	server := startPairingServer(t)
	var stdout bytes.Buffer
	e := &env{stdin: strings.NewReader(""), stdout: &stdout, stderr: io.Discard, newPeer: netconfig.Loopback()}
	if code := e.run(context.Background(), []string{"receive", "--json", "--server", server, "7-anchor-badge"}); code != exitFailure {
		t.Fatalf("exit %d", code)
	}
	if !strings.Contains(stdout.String(), `"event":"error"`) {
		t.Fatalf("no error event on stdout: %q", stdout.String())
	}
}

func TestCLIUnresponsivePairingServer(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			defer c.Close() // accept, then say nothing
		}
	}()
	var stderr syncBuffer
	e := &env{stdin: strings.NewReader(""), stdout: io.Discard, stderr: &stderr, newPeer: netconfig.Loopback()}
	start := time.Now()
	code := e.run(context.Background(), []string{"send", "--connect-timeout", "1s", "--server", "ws://" + ln.Addr().String(), writeSource(t, "f", "x")})
	if code != exitFailure || !strings.Contains(stderr.String(), "did not answer within 1s") {
		t.Fatalf("exit %d:\n%s", code, stderr.String())
	}
	if d := time.Since(start); d > 10*time.Second {
		t.Fatalf("gave up after %v", d)
	}
}

// TestCLIPairedReceiverUsesConnectTimeout pairs through the server but gives
// the receiver no network path, and checks it gives up after
// --connect-timeout (not the 10-minute paste wait) with the TURN hint.
func TestCLIPairedReceiverUsesConnectTimeout(t *testing.T) {
	server := startPairingServer(t)
	noPath := func() (*webrtc.PeerConnection, error) {
		s := webrtc.SettingEngine{}
		s.SetInterfaceFilter(func(string) bool { return false }) // no candidates at all
		s.SetICETimeouts(5*time.Second, 0, 2*time.Second)
		return webrtc.NewAPI(webrtc.WithSettingEngine(s)).NewPeerConnection(webrtc.Configuration{})
	}
	codes := make(chan string, 1)
	sender := &env{stdin: strings.NewReader(""), stdout: &lineWriter{lines: codes}, stderr: io.Discard, newPeer: noPath}
	go sender.run(context.Background(), []string{"send", "--connect-timeout", "2s", "--server", server, writeSource(t, "f", "x")})
	var code string
	select {
	case code = <-codes:
	case <-time.After(cliTimeout):
		t.Fatal("no code")
	}
	var stderr syncBuffer
	receiver := &env{stdin: strings.NewReader(""), stdout: io.Discard, stderr: &stderr, newPeer: noPath}
	start := time.Now()
	exit := receiver.run(context.Background(), []string{"receive", "--connect-timeout", "2s", "--server", server, "-y", "--out", t.TempDir(), code})
	if d := time.Since(start); d > 20*time.Second {
		t.Fatalf("receiver waited %v", d)
	}
	if exit != exitFailure || !strings.Contains(stderr.String(), "timed out connecting") || !strings.Contains(stderr.String(), "TURN relay") {
		t.Fatalf("exit %d:\n%s", exit, stderr.String())
	}
}
