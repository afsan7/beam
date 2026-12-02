package main

import (
	"context"
	"io"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/afsan7/beam/internal/devices"
	"github.com/afsan7/beam/internal/netconfig"
	"github.com/afsan7/beam/internal/signaling/lan"
)

// freeUDPPort returns a UDP port that was free a moment ago, for a test's
// own local-network discovery.
func freeUDPPort(t *testing.T) int {
	t.Helper()
	c, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	return c.LocalAddr().(*net.UDPAddr).Port
}

// lanEnv is a CLI environment whose local-network discovery stays on
// loopback (on port), with its own saved devices in dir.
func lanEnv(port int, dir, stdin string, stdout io.Writer, stderr *syncBuffer) *env {
	return &env{
		stdin: strings.NewReader(stdin), stdout: stdout, stderr: stderr,
		newPeer: netconfig.Loopback(),
		lan:     lan.Options{Loopback: true, Port: port},
		devices: dir,
	}
}

func waitCode(t *testing.T, codes <-chan string, stderr *syncBuffer) string {
	t.Helper()
	select {
	case c := <-codes:
		return c
	case <-time.After(cliTimeout):
		t.Fatalf("no code printed:\n%s", stderr.String())
		return ""
	}
}

func waitExit(t *testing.T, name string, done <-chan int, stderr *syncBuffer) int {
	t.Helper()
	select {
	case c := <-done:
		return c
	case <-time.After(cliTimeout):
		t.Fatalf("%s did not finish:\n%s", name, stderr.String())
		return -1
	}
}

func checkFile(t *testing.T, path, want string) {
	t.Helper()
	if data, err := os.ReadFile(path); err != nil || string(data) != want {
		t.Fatalf("%s = %q, %v; want %q", filepath.Base(path), data, err, want)
	}
}

func TestCLILocalNetworkCode(t *testing.T) {
	port := freeUDPPort(t)
	src := writeSource(t, "lan.txt", "found on the local network")
	out := t.TempDir()

	codes := make(chan string, 1)
	var sendErr, recvErr syncBuffer
	sender := lanEnv(port, t.TempDir(), "", &lineWriter{lines: codes}, &sendErr)
	sent := make(chan int, 1)
	go func() { sent <- sender.run(context.Background(), []string{"send", src}) }()
	code := waitCode(t, codes, &sendErr)
	if !strings.Contains(sendErr.String(), "on the same network") {
		t.Fatalf("sender did not say where the code works:\n%s", sendErr.String())
	}
	receiver := lanEnv(port, t.TempDir(), "", io.Discard, &recvErr)
	if c := receiver.run(context.Background(), []string{"receive", "-y", "--out", out, code}); c != exitOK {
		t.Fatalf("receive exited %d:\n%s", c, recvErr.String())
	}
	if c := waitExit(t, "sender", sent, &sendErr); c != exitOK {
		t.Fatalf("send exited %d:\n%s", c, sendErr.String())
	}
	checkFile(t, filepath.Join(out, "lan.txt"), "found on the local network")
}

func TestCLILocalNetworkCodeNotFound(t *testing.T) {
	var stderr syncBuffer
	e := lanEnv(freeUDPPort(t), t.TempDir(), "", io.Discard, &stderr)
	ctx, cancel := context.WithTimeout(context.Background(), cliTimeout)
	defer cancel()
	start := time.Now()
	// minJoin bounds the search, however short --connect-timeout is.
	if c := e.run(ctx, []string{"receive", "--connect-timeout", "1s", "--out", t.TempDir(), "7-anchor-badge"}); c != exitFailure {
		t.Fatalf("exit %d:\n%s", c, stderr.String())
	}
	if !strings.Contains(stderr.String(), "no sender with code 7 on this network") {
		t.Fatalf("unhelpful message:\n%s", stderr.String())
	}
	if d := time.Since(start); d < minJoin-time.Second {
		t.Fatalf("gave up after %s", d)
	}
}

// pairDevices runs beam pair on both sides; server "" pairs over the local
// network.
func pairDevices(t *testing.T, port int, server, dirA, dirB string) {
	t.Helper()
	extra := []string{}
	if server != "" {
		extra = []string{"--server", server}
	}
	codes := make(chan string, 1)
	var errA, errB syncBuffer
	a := lanEnv(port, dirA, "", &lineWriter{lines: codes}, &errA)
	doneA := make(chan int, 1)
	go func() {
		doneA <- a.run(context.Background(), append([]string{"pair", "--name", "Desk Top.local"}, extra...))
	}()
	code := waitCode(t, codes, &errA)
	b := lanEnv(port, dirB, "", io.Discard, &errB)
	if c := b.run(context.Background(), append([]string{"pair", "--name", "lap", code}, extra...)); c != exitOK {
		t.Fatalf("pair CODE exited %d:\n%s", c, errB.String())
	}
	if c := waitExit(t, "pair", doneA, &errA); c != exitOK {
		t.Fatalf("pair exited %d:\n%s", c, errA.String())
	}
	if !strings.Contains(errB.String(), "beam send --to Desk-Top") {
		t.Fatalf("pair did not explain what comes next:\n%s", errB.String())
	}
	for dir, want := range map[string]string{dirA: "lap", dirB: "Desk-Top"} {
		s, err := devices.Load(dir)
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := s.Get(want); !ok || len(s.List()) != 1 {
			t.Fatalf("saved devices = %v, want only %s", s.List(), want)
		}
	}
}

func TestCLISavedDevicesOnLocalNetwork(t *testing.T) {
	port := freeUDPPort(t)
	dirA, dirB := t.TempDir(), t.TempDir()
	pairDevices(t, port, "", dirA, dirB)

	// receive --from, then send --to.
	out := t.TempDir()
	var sendErr, recvErr syncBuffer
	receiver := lanEnv(port, dirB, "y\n", io.Discard, &recvErr)
	received := make(chan int, 1)
	go func() {
		received <- receiver.run(context.Background(), []string{"receive", "--from", "desk-top", "--out", out})
	}()
	sender := lanEnv(port, dirA, "", io.Discard, &sendErr)
	if c := sender.run(context.Background(), []string{"send", "--to", "lap", writeSource(t, "one.txt", "first")}); c != exitOK {
		t.Fatalf("send --to exited %d:\n%s", c, sendErr.String())
	}
	if c := waitExit(t, "receive --from", received, &recvErr); c != exitOK {
		t.Fatalf("receive --from exited %d:\n%s", c, recvErr.String())
	}
	checkFile(t, filepath.Join(out, "one.txt"), "first")
	if !strings.Contains(recvErr.String(), "Incoming from Desk-Top") {
		t.Fatalf("the prompt did not name the device:\n%s", recvErr.String())
	}

	// send --to first, then an inbox that takes two transfers.
	inboxOut := t.TempDir()
	var inboxErr syncBuffer
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	inbox := lanEnv(port, dirB, "", io.Discard, &inboxErr)
	inboxDone := make(chan int, 1)
	for i, name := range []string{"two.txt", "three.txt"} {
		var errS syncBuffer
		s := lanEnv(port, dirA, "", io.Discard, &errS)
		sent := make(chan int, 1)
		go func() {
			sent <- s.run(context.Background(), []string{"send", "--to", "LAP", writeSource(t, name, name)})
		}()
		if i == 0 {
			go func() { inboxDone <- inbox.run(ctx, []string{"receive", "--inbox", "-y", "--out", inboxOut}) }()
		}
		if c := waitExit(t, "send --to", sent, &errS); c != exitOK {
			t.Fatalf("send --to %s exited %d:\n%s\ninbox:\n%s", name, c, errS.String(), inboxErr.String())
		}
		checkFile(t, filepath.Join(inboxOut, name), name)
	}
	cancel()
	if c := waitExit(t, "inbox", inboxDone, &inboxErr); c != exitInterrupted {
		t.Fatalf("inbox exited %d:\n%s", c, inboxErr.String())
	}
}

func TestCLISavedDevicesThroughServer(t *testing.T) {
	server := startPairingServer(t)
	port := freeUDPPort(t) // unused by the server path; keeps discovery local
	dirA, dirB := t.TempDir(), t.TempDir()
	pairDevices(t, port, server, dirA, dirB)

	// The sender arrives first and waits for the receiver.
	out := t.TempDir()
	var sendErr, recvErr syncBuffer
	sender := lanEnv(port, dirA, "", io.Discard, &sendErr)
	sent := make(chan int, 1)
	go func() {
		sent <- sender.run(context.Background(), []string{"send", "--server", server, "--to", "lap", writeSource(t, "s.txt", "via server")})
	}()
	deadline := time.Now().Add(cliTimeout)
	for !strings.Contains(sendErr.String(), "Waiting for lap") {
		if time.Now().After(deadline) {
			t.Fatalf("sender never waited:\n%s", sendErr.String())
		}
		time.Sleep(10 * time.Millisecond)
	}
	receiver := lanEnv(port, dirB, "", io.Discard, &recvErr)
	if c := receiver.run(context.Background(), []string{"receive", "--server", server, "--from", "Desk-Top", "-y", "--out", out}); c != exitOK {
		t.Fatalf("receive --from exited %d:\n%s", c, recvErr.String())
	}
	if c := waitExit(t, "send --to", sent, &sendErr); c != exitOK {
		t.Fatalf("send --to exited %d:\n%s", c, sendErr.String())
	}
	checkFile(t, filepath.Join(out, "s.txt"), "via server")
}

func TestCLIForgottenDeviceIsNotMet(t *testing.T) {
	server := startPairingServer(t)
	port := freeUDPPort(t)
	dirA, dirB := t.TempDir(), t.TempDir()
	pairDevices(t, port, server, dirA, dirB)
	// The receiver forgets the sender: its inbox no longer waits at their
	// mailbox, so the sender waits in vain until it gives up. (A mailbox
	// reached with the wrong secret is refused; see the rendezvous tests.)
	if err := mustLoad(t, dirB).Remove("desk-top"); err != nil {
		t.Fatal(err)
	}
	var errB syncBuffer
	if c := lanEnv(port, dirB, "", io.Discard, &errB).run(context.Background(), []string{"receive", "--inbox"}); c != exitUsage {
		t.Fatalf("inbox with no devices left: exit %d\n%s", c, errB.String())
	}
	var sendErr syncBuffer
	ctx, cancel := context.WithCancel(context.Background())
	sender := lanEnv(port, dirA, "", io.Discard, &sendErr)
	done := make(chan int, 1)
	go func() {
		done <- sender.run(ctx, []string{"send", "--server", server, "--to", "lap", writeSource(t, "x", "x")})
	}()
	deadline := time.Now().Add(cliTimeout)
	for !strings.Contains(sendErr.String(), "Waiting for lap") {
		if time.Now().After(deadline) {
			t.Fatalf("sender never waited:\n%s", sendErr.String())
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	if c := waitExit(t, "send --to", done, &sendErr); c != exitInterrupted {
		t.Fatalf("interrupted wait exited %d:\n%s", c, sendErr.String())
	}
}

// TestCLISendNeverMeetsOwnInbox runs both computers' inboxes, then sends
// from one of them: the files must reach the other computer, not the
// sender's own inbox, and the two inboxes must not tie each other up.
func TestCLISendNeverMeetsOwnInbox(t *testing.T) {
	for _, viaServer := range []bool{false, true} {
		t.Run(map[bool]string{false: "local network", true: "server"}[viaServer], func(t *testing.T) {
			server := ""
			extra := []string{}
			if viaServer {
				server = startPairingServer(t)
				extra = []string{"--server", server}
			}
			port := freeUDPPort(t)
			dirA, dirB := t.TempDir(), t.TempDir()
			pairDevices(t, port, server, dirA, dirB)

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			outA, outB := t.TempDir(), t.TempDir()
			var errA, errB, sendErr syncBuffer
			doneA, doneB := make(chan int, 1), make(chan int, 1)
			go func() {
				doneA <- lanEnv(port, dirA, "", io.Discard, &errA).run(ctx, append([]string{"receive", "--inbox", "-y", "--out", outA}, extra...))
			}()
			go func() {
				doneB <- lanEnv(port, dirB, "", io.Discard, &errB).run(ctx, append([]string{"receive", "--inbox", "-y", "--out", outB}, extra...))
			}()
			time.Sleep(300 * time.Millisecond) // let both inboxes start waiting
			sender := lanEnv(port, dirA, "", io.Discard, &sendErr)
			if c := sender.run(context.Background(), append([]string{"send", "--to", "lap", writeSource(t, "x.txt", "for B")}, extra...)); c != exitOK {
				t.Fatalf("send exited %d:\n%s\ninbox A:\n%s\ninbox B:\n%s", c, sendErr.String(), errA.String(), errB.String())
			}
			checkFile(t, filepath.Join(outB, "x.txt"), "for B")
			if entries, _ := os.ReadDir(outA); len(entries) != 0 {
				t.Fatalf("the sender's own inbox received %v", entries)
			}
			cancel()
			for _, d := range []chan int{doneA, doneB} {
				if c := waitExit(t, "inbox", d, &errA); c != exitInterrupted {
					t.Fatalf("inbox exited %d:\nA:\n%s\nB:\n%s", c, errA.String(), errB.String())
				}
			}
		})
	}
}

// TestCLIPairingNeedsBothSides checks that a pairing one side cannot save is
// kept by neither.
func TestCLIPairingNeedsBothSides(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("uses directory permissions")
	}
	port := freeUDPPort(t)
	dirA, dirB := t.TempDir(), t.TempDir()
	if err := os.Chmod(dirB, 0o500); err != nil { // B cannot write its store
		t.Fatal(err)
	}
	defer os.Chmod(dirB, 0o700)
	codes := make(chan string, 1)
	var errA, errB syncBuffer
	doneA := make(chan int, 1)
	go func() {
		doneA <- lanEnv(port, dirA, "", &lineWriter{lines: codes}, &errA).run(context.Background(), []string{"pair", "--name", "a"})
	}()
	code := waitCode(t, codes, &errA)
	if c := lanEnv(port, dirB, "", io.Discard, &errB).run(context.Background(), []string{"pair", "--name", "b", code}); c != exitFailure {
		t.Fatalf("pair on the read-only side exited %d:\n%s", c, errB.String())
	}
	if c := waitExit(t, "pair", doneA, &errA); c != exitFailure || !strings.Contains(errA.String(), "neither keeps the pairing") {
		t.Fatalf("pair on the other side exited %d:\n%s", c, errA.String())
	}
	if list := mustLoad(t, dirA).List(); len(list) != 0 {
		t.Fatalf("one-sided pairing kept: %v", list)
	}
}

func mustLoad(t *testing.T, dir string) *devices.Store {
	t.Helper()
	s, err := devices.Load(dir)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestCLIDevicesCommand(t *testing.T) {
	dir := t.TempDir()
	run := func(args ...string) (int, string, string) {
		var out strings.Builder
		var errOut syncBuffer
		e := lanEnv(freeUDPPort(t), dir, "", &out, &errOut)
		return e.run(context.Background(), args), out.String(), errOut.String()
	}
	if c, _, errOut := run("devices"); c != exitOK || !strings.Contains(errOut, "No saved devices") {
		t.Fatalf("empty list: %d %q", c, errOut)
	}
	s := mustLoad(t, dir)
	if _, err := s.Add("laptop", make([]byte, devices.SecretSize), false); err != nil {
		t.Fatal(err)
	}
	if c, out, _ := run("devices"); c != exitOK || !strings.HasPrefix(out, "laptop ") {
		t.Fatalf("list: %d %q", c, out)
	}
	if c, _, _ := run("devices", "rename", "laptop", "work"); c != exitOK {
		t.Fatal("rename failed")
	}
	for _, args := range [][]string{
		{"devices", "remove", "laptop"},
		{"devices", "rename", "work", "bad name"},
		{"devices", "frobnicate"},
		{"send", "--to", "nobody", writeSource(t, "f", "x")},
		{"send", "--to", "work", "--manual", writeSource(t, "f", "x")},
		{"receive", "--from", "nobody"},
		{"receive", "--from", "work", "--inbox"},
		{"receive", "--inbox", "7-anchor-badge"},
		{"receive", "--manual", "7-anchor-badge"},
		{"pair", "--as", "bad name"},
		{"pair", "--manual"},
	} {
		if c, _, errOut := run(args...); c != exitUsage {
			t.Errorf("%v: exit %d, want %d\n%s", args, c, exitUsage, errOut)
		}
	}
	if c, _, _ := run("devices", "remove", "WORK"); c != exitOK {
		t.Fatal("remove failed")
	}
	if c, _, errOut := run("receive", "--inbox"); c != exitUsage || !strings.Contains(errOut, "no saved devices") {
		t.Fatalf("inbox with no devices: %d %q", c, errOut)
	}
}
