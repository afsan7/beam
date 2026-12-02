package transfer

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/afsan7/beam/internal/netconfig"
	"github.com/afsan7/beam/internal/protocol"
	"github.com/afsan7/beam/internal/signaling/memory"
	"github.com/pion/webrtc/v4"
	"go.uber.org/goleak"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

const testTimeout = 60 * time.Second

func randomBytes(n int, seed uint64) []byte {
	b := make([]byte, n)
	rng := rand.NewChaCha8([32]byte{byte(seed), byte(seed >> 8), 1})
	_, _ = rng.Read(b)
	return b
}

func writeFiles(t testing.TB, dir string, contents map[string][]byte) []string {
	t.Helper()
	names := make([]string, 0, len(contents))
	for name := range contents {
		names = append(names, name)
	}
	sort.Strings(names)
	paths := make([]string, len(names))
	for i, name := range names {
		paths[i] = filepath.Join(dir, name)
		if err := os.WriteFile(paths[i], contents[name], 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return paths
}

type countingReporter struct {
	bytes atomic.Int64
	files atomic.Int64
	first chan struct{}
	once  sync.Once
}

func newCountingReporter() *countingReporter { return &countingReporter{first: make(chan struct{})} }

func (r *countingReporter) Status(string)            {}
func (r *countingReporter) Notice(string)            {}
func (r *countingReporter) Start(protocol.Manifest)  {}
func (r *countingReporter) FileStart(protocol.Entry) {}
func (r *countingReporter) Progress(n int64) {
	r.bytes.Add(n)
	r.once.Do(func() { close(r.first) })
}
func (r *countingReporter) FileDone(protocol.Entry, string) { r.files.Add(1) }

type pairConfig struct {
	noResume    bool
	lanes       int
	confirm     func(context.Context, protocol.Manifest) (bool, error)
	senderCtx   context.Context
	receiverCtx context.Context
	senderRep   Reporter
	receiverRep Reporter
	idle        time.Duration
	// newPeer replaces netconfig.Loopback for both ends.
	newPeer PeerFactory
	// noTrickle hides the signalers' trickle support, so both ends send
	// fully gathered descriptions as with copy and paste.
	noTrickle bool
}

// plainSignaler offers only Send and Receive: no trickle.
type plainSignaler struct{ Signaler }

type pairResult struct {
	send, recv       Result
	sendErr, recvErr error
}

func acceptAll(context.Context, protocol.Manifest) (bool, error) { return true, nil }

func runPair(t testing.TB, plan Plan, out string, cfg pairConfig) pairResult {
	t.Helper()
	if cfg.confirm == nil {
		cfg.confirm = acceptAll
	}
	if cfg.senderCtx == nil {
		cfg.senderCtx = context.Background()
	}
	if cfg.receiverCtx == nil {
		cfg.receiverCtx = context.Background()
	}
	a, b := memory.Pair()
	var sa, sb Signaler = a, b
	if cfg.noTrickle {
		sa, sb = plainSignaler{a}, plainSignaler{b}
	}
	newPeer := cfg.newPeer
	if newPeer == nil {
		newPeer = netconfig.Loopback()
	}
	sender := NewSender(plan, SenderOptions{
		Options: Options{NewPeer: newPeer, Signaler: sa, Reporter: cfg.senderRep, IdleTimeout: cfg.idle},
		Lanes:   cfg.lanes,
	})
	receiver := NewReceiver(ReceiverOptions{
		Options:  Options{NewPeer: newPeer, Signaler: sb, Reporter: cfg.receiverRep, IdleTimeout: cfg.idle},
		Dir:      out,
		Confirm:  cfg.confirm,
		NoResume: cfg.noResume,
	})

	var res pairResult
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); res.send, res.sendErr = sender.Run(cfg.senderCtx) }()
	go func() { defer wg.Done(); res.recv, res.recvErr = receiver.Run(cfg.receiverCtx) }()
	finished := make(chan struct{})
	go func() { wg.Wait(); close(finished) }()
	select {
	case <-finished:
	case <-time.After(testTimeout):
		buf := make([]byte, 1<<20)
		t.Fatalf("transfer did not finish within %v\n%s", testTimeout, buf[:runtime.Stack(buf, true)])
	}
	return res
}

func digest(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// assertNoLeftovers checks that out holds exactly want (relative paths) and
// no staging directory.
func assertOutput(t *testing.T, out string, want ...string) {
	t.Helper()
	var got []string
	_ = filepath.WalkDir(out, func(p string, d fs.DirEntry, err error) error {
		if err != nil || p == out {
			return err
		}
		rel, _ := filepath.Rel(out, p)
		if d.IsDir() {
			if rel == StagingDir {
				t.Errorf("staging directory %s was left behind", rel)
			}
			return nil
		}
		got = append(got, filepath.ToSlash(rel))
		return nil
	})
	sort.Strings(got)
	sort.Strings(want)
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("output files = %v, want %v", got, want)
	}
}

func TestRoundTrip(t *testing.T) {
	sizes := []int{0, 1, protocol.ChunkSize - 1, protocol.ChunkSize, protocol.ChunkSize + 1, 5 << 20}
	contents := map[string][]byte{}
	for i, n := range sizes {
		contents[fmt.Sprintf("f%d.bin", i)] = randomBytes(n, uint64(i))
	}
	for _, lanes := range []int{1, 4} {
		t.Run(fmt.Sprintf("lanes=%d", lanes), func(t *testing.T) {
			src, out := t.TempDir(), t.TempDir()
			paths := writeFiles(t, src, contents)
			if err := os.Chmod(paths[1], 0o755); err != nil {
				t.Fatal(err)
			}
			mtime := time.Date(2020, 1, 2, 3, 4, 5, 0, time.UTC)
			if err := os.Chtimes(paths[2], mtime, mtime); err != nil {
				t.Fatal(err)
			}
			plan, err := PlanPaths(paths)
			if err != nil {
				t.Fatal(err)
			}
			sendRep, recvRep := newCountingReporter(), newCountingReporter()
			res := runPair(t, plan, out, pairConfig{lanes: lanes, senderRep: sendRep, receiverRep: recvRep})
			if res.sendErr != nil || res.recvErr != nil {
				t.Fatalf("sender: %v, receiver: %v", res.sendErr, res.recvErr)
			}
			var names []string
			for name := range contents {
				names = append(names, name)
			}
			assertOutput(t, out, names...)
			for _, p := range paths {
				if digest(t, p) != digest(t, filepath.Join(out, filepath.Base(p))) {
					t.Fatalf("%s differs", filepath.Base(p))
				}
			}
			if res.send.Files != len(sizes) || res.recv.Files != len(sizes) || len(res.recv.Saved) != len(sizes) {
				t.Fatalf("results: send %+v recv %+v", res.send, res.recv)
			}
			if got, want := recvRep.bytes.Load(), plan.Manifest.Total; got != want {
				t.Fatalf("receiver progress %d bytes, want %d", got, want)
			}
			if sendRep.files.Load() != int64(len(sizes)) || recvRep.files.Load() != int64(len(sizes)) {
				t.Fatalf("FileDone counts: send %d recv %d", sendRep.files.Load(), recvRep.files.Load())
			}
			info, err := os.Stat(filepath.Join(out, filepath.Base(paths[1])))
			if err != nil || info.Mode().Perm() != 0o755 {
				t.Fatalf("executable bit not preserved: %v %v", info.Mode(), err)
			}
			info, err = os.Stat(filepath.Join(out, filepath.Base(paths[2])))
			if err != nil || !info.ModTime().Equal(mtime) {
				t.Fatalf("mtime not preserved: %v %v", info.ModTime(), err)
			}
		})
	}
}

func TestManyFiles(t *testing.T) {
	src, out := t.TempDir(), t.TempDir()
	contents := map[string][]byte{}
	for i := range 1000 {
		contents[fmt.Sprintf("f%04d", i)] = randomBytes(i%5000, uint64(i))
	}
	plan, err := PlanPaths(writeFiles(t, src, contents))
	if err != nil {
		t.Fatal(err)
	}
	res := runPair(t, plan, out, pairConfig{})
	if res.sendErr != nil || res.recvErr != nil {
		t.Fatalf("sender: %v, receiver: %v", res.sendErr, res.recvErr)
	}
	if res.recv.Files != 1000 {
		t.Fatalf("received %d files", res.recv.Files)
	}
}

func TestNoClobber(t *testing.T) {
	src, out := t.TempDir(), t.TempDir()
	paths := writeFiles(t, src, map[string][]byte{"a.txt": []byte("new"), ".env": []byte("x")})
	for _, name := range []string{"a.txt", "a-1.txt", ".env"} {
		if err := os.WriteFile(filepath.Join(out, name), []byte("old"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	plan, err := PlanPaths(paths)
	if err != nil {
		t.Fatal(err)
	}
	res := runPair(t, plan, out, pairConfig{})
	if res.sendErr != nil || res.recvErr != nil {
		t.Fatalf("sender: %v, receiver: %v", res.sendErr, res.recvErr)
	}
	assertOutput(t, out, "a.txt", "a-1.txt", "a-2.txt", ".env", ".env-1")
	for _, name := range []string{"a.txt", "a-1.txt", ".env"} {
		if data, _ := os.ReadFile(filepath.Join(out, name)); string(data) != "old" {
			t.Fatalf("%s was overwritten", name)
		}
	}
	if data, _ := os.ReadFile(filepath.Join(out, "a-2.txt")); string(data) != "new" {
		t.Fatalf("a-2.txt = %q", data)
	}
}

func TestReject(t *testing.T) {
	src, out := t.TempDir(), t.TempDir()
	plan, err := PlanPaths(writeFiles(t, src, map[string][]byte{"a": []byte("x")}))
	if err != nil {
		t.Fatal(err)
	}
	var seen protocol.Manifest
	res := runPair(t, plan, out, pairConfig{confirm: func(_ context.Context, m protocol.Manifest) (bool, error) {
		seen = m
		return false, nil
	}})
	if !errors.Is(res.sendErr, ErrRejected) || !errors.Is(res.recvErr, ErrRejected) {
		t.Fatalf("sender: %v, receiver: %v; want ErrRejected for both", res.sendErr, res.recvErr)
	}
	if len(seen.Entries) != 1 || seen.Entries[0].Path != "a" {
		t.Fatalf("Confirm saw manifest %+v", seen)
	}
	assertOutput(t, out)
}

func TestSenderCancelMidTransfer(t *testing.T) {
	src, out := t.TempDir(), t.TempDir()
	plan, err := PlanPaths(writeFiles(t, src, map[string][]byte{"big": randomBytes(64<<20, 9)}))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	recvRep := newCountingReporter()
	go func() {
		<-recvRep.first
		cancel()
	}()
	res := runPair(t, plan, out, pairConfig{senderCtx: ctx, receiverRep: recvRep, noResume: true})
	if !errors.Is(res.sendErr, context.Canceled) {
		t.Fatalf("sender: %v, want context.Canceled", res.sendErr)
	}
	var peerErr *PeerError
	if !errors.As(res.recvErr, &peerErr) && !errors.Is(res.recvErr, ErrPeerClosed) {
		t.Fatalf("receiver: %v, want the sender's cancellation", res.recvErr)
	}
	assertOutput(t, out)
}

func TestReceiverCancelDuringConsent(t *testing.T) {
	src, out := t.TempDir(), t.TempDir()
	plan, err := PlanPaths(writeFiles(t, src, map[string][]byte{"a": []byte("x")}))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	res := runPair(t, plan, out, pairConfig{receiverCtx: ctx, confirm: func(c context.Context, _ protocol.Manifest) (bool, error) {
		cancel()
		<-c.Done()
		return false, c.Err()
	}})
	if !errors.Is(res.recvErr, context.Canceled) {
		t.Fatalf("receiver: %v, want context.Canceled", res.recvErr)
	}
	var peerErr *PeerError
	if !errors.As(res.sendErr, &peerErr) || peerErr.Reason != "cancelled" {
		t.Fatalf("sender: %v, want peer error 'cancelled'", res.sendErr)
	}
	assertOutput(t, out)
}

func TestSourceChangedBeforeSend(t *testing.T) {
	src, out := t.TempDir(), t.TempDir()
	paths := writeFiles(t, src, map[string][]byte{"a": []byte("original")})
	plan, err := PlanPaths(paths)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(paths[0], []byte("changed!!"), 0o644); err != nil {
		t.Fatal(err)
	}
	res := runPair(t, plan, out, pairConfig{})
	if !errors.Is(res.sendErr, errSourceChanged) {
		t.Fatalf("sender: %v, want errSourceChanged", res.sendErr)
	}
	var peerErr *PeerError
	if !errors.As(res.recvErr, &peerErr) {
		t.Fatalf("receiver: %v, want a peer error", res.recvErr)
	}
	assertOutput(t, out)
}

func TestReceiverWriteFailure(t *testing.T) {
	if runtime.GOOS == "windows" || os.Geteuid() == 0 {
		t.Skip("relies on Unix permissions for a non-root user")
	}
	src, out := t.TempDir(), t.TempDir()
	plan, err := PlanPaths(writeFiles(t, src, map[string][]byte{"a": []byte("x")}))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(out, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(out, 0o755) })
	res := runPair(t, plan, out, pairConfig{})
	if !errors.Is(res.recvErr, errWrite) {
		t.Fatalf("receiver: %v, want a write error", res.recvErr)
	}
	var peerErr *PeerError
	if !errors.As(res.sendErr, &peerErr) || peerErr.Reason != "could not save a file" {
		t.Fatalf("sender: %v, want peer error 'could not save a file'", res.sendErr)
	}
}

func TestPlanPathsRejectsDuplicatesAndMissing(t *testing.T) {
	dir := t.TempDir()
	a := filepath.Join(dir, "x", "same.txt")
	b := filepath.Join(dir, "y", "SAME.txt")
	for _, p := range []string{a, b} {
		_ = os.MkdirAll(filepath.Dir(p), 0o755)
		_ = os.WriteFile(p, nil, 0o644)
	}
	if _, err := PlanPaths([]string{a, b}); err == nil {
		t.Fatal("duplicate names were accepted")
	}
	if _, err := PlanPaths([]string{filepath.Join(dir, "missing")}); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("missing file: %v", err)
	}
}

func TestNumbered(t *testing.T) {
	cases := map[string]string{
		"a.txt": "a-3.txt", "dir/a.tar.gz": "dir/a.tar-3.gz", ".env": ".env-3", "noext": "noext-3", "d/.x": "d/.x-3",
	}
	for in, want := range cases {
		if got := numbered(in, 3); got != want {
			t.Errorf("numbered(%q, 3) = %q, want %q", in, got, want)
		}
	}
	if numbered("a.txt", 0) != "a.txt" {
		t.Fatal("numbered(_, 0) changed the name")
	}
}

// fakeSender drives the sending side of the protocol by hand against a real
// Receiver, so tests can send messages a correct sender never would.
type fakeSender struct {
	t       *testing.T
	pc      *webrtc.PeerConnection
	control *webrtc.DataChannel
	lane    *webrtc.DataChannel
	msgs    chan protocol.Message
	opened  chan struct{}
}

func startFakeSender(t *testing.T, out string, confirm func(context.Context, protocol.Manifest) (bool, error), extraLabels ...string) (*fakeSender, <-chan error) {
	t.Helper()
	pc, err := netconfig.Loopback()()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pc.Close() })
	f := &fakeSender{t: t, pc: pc, msgs: make(chan protocol.Message, 16), opened: make(chan struct{})}
	f.control, _ = pc.CreateDataChannel(protocol.ControlLabel, nil)
	f.lane, _ = pc.CreateDataChannel(protocol.LaneLabel(0), nil)
	for _, label := range extraLabels {
		_, _ = pc.CreateDataChannel(label, nil)
	}
	var once sync.Once
	f.control.OnOpen(func() { once.Do(func() { close(f.opened) }) })
	f.control.OnMessage(func(msg webrtc.DataChannelMessage) {
		m, err := protocol.Decode(msg.Data)
		if err == nil {
			f.msgs <- m
		}
	})

	a, b := memory.Pair()
	if confirm == nil {
		confirm = acceptAll
	}
	receiver := NewReceiver(ReceiverOptions{
		Options: Options{NewPeer: netconfig.Loopback(), Signaler: b},
		Dir:     out,
		Confirm: confirm,
	})
	result := make(chan error, 1)
	go func() {
		_, err := receiver.Run(context.Background())
		result <- err
	}()

	offer, err := pc.CreateOffer(nil)
	if err != nil {
		t.Fatal(err)
	}
	gathered := webrtc.GatheringCompletePromise(pc)
	if err := pc.SetLocalDescription(offer); err != nil {
		t.Fatal(err)
	}
	<-gathered
	ctx := context.Background()
	if err := a.Send(ctx, *pc.LocalDescription()); err != nil {
		t.Fatal(err)
	}
	answer, err := a.Receive(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := pc.SetRemoteDescription(answer); err != nil {
		t.Fatal(err)
	}
	trickleCtx, stopTrickle := context.WithCancel(ctx)
	trickled := make(chan struct{})
	go func() {
		defer close(trickled)
		for {
			cands, last, err := a.ReceiveCandidates(trickleCtx)
			if err != nil {
				return
			}
			for _, c := range cands {
				_ = pc.AddICECandidate(webrtc.ICECandidateInit{Candidate: c})
			}
			if last {
				return
			}
		}
	}()
	t.Cleanup(func() { stopTrickle(); <-trickled })
	select {
	case <-f.opened:
	case err := <-result:
		result <- err // the receiver ended first, e.g. rejecting a channel
	case <-time.After(testTimeout):
		t.Fatal("control channel did not open")
	}
	return f, result
}

func (f *fakeSender) send(dc *webrtc.DataChannel, m protocol.Message) {
	f.t.Helper()
	data, err := protocol.Encode(m)
	if err != nil {
		f.t.Fatal(err)
	}
	if err := dc.SendText(string(data)); err != nil {
		f.t.Fatal(err)
	}
}

func (f *fakeSender) expect(want protocol.Type) protocol.Message {
	f.t.Helper()
	select {
	case m := <-f.msgs:
		if m.T != want {
			f.t.Fatalf("got %q (%+v), want %q", m.T, m, want)
		}
		return m
	case <-time.After(testTimeout):
		f.t.Fatalf("timed out waiting for %q", want)
		return protocol.Message{}
	}
}

// handshake completes hello and sends manifest m as a single page.
func (f *fakeSender) handshake(m protocol.Manifest) {
	f.t.Helper()
	f.send(f.control, protocol.Message{T: protocol.TypeHello, Version: protocol.Version})
	f.expect(protocol.TypeHello)
	f.send(f.control, protocol.Message{T: protocol.TypeManifest, Count: len(m.Entries), Total: m.Total, Entries: m.Entries, Last: true})
}

func waitErr(t *testing.T, result <-chan error) error {
	t.Helper()
	select {
	case err := <-result:
		return err
	case <-time.After(testTimeout):
		t.Fatal("receiver did not finish")
		return nil
	}
}

func oneFile(path string, size int64) protocol.Manifest {
	return protocol.Manifest{Entries: []protocol.Entry{{ID: 0, Path: path, Size: size, Mode: 0o644}}, Total: size}
}

func sha(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func TestReceiverRejectsMaliciousManifest(t *testing.T) {
	for name, m := range map[string]protocol.Manifest{
		"staging dir":   oneFile(".beam/x", 1),
		"staging case":  oneFile(".BEAM/x", 1),
		"staging entry": {Entries: []protocol.Entry{{ID: 0, Path: ".beam", Dir: true}}},
		"traversal":     oneFile("../escape", 1),
		"absolute":      oneFile("/etc/passwd", 1),
		"bad total":     {Entries: []protocol.Entry{{ID: 0, Path: "a", Size: 5}}, Total: 1},
	} {
		t.Run(name, func(t *testing.T) {
			out := t.TempDir()
			confirmed := false
			f, result := startFakeSender(t, out, func(context.Context, protocol.Manifest) (bool, error) {
				confirmed = true
				return true, nil
			})
			f.handshake(m)
			if err := waitErr(t, result); !errors.Is(err, protocol.ErrProtocol) {
				t.Fatalf("receiver: %v, want protocol error", err)
			}
			if confirmed {
				t.Fatal("receiver asked for consent on an invalid manifest")
			}
			f.expect(protocol.TypeError)
			assertOutput(t, out)
			if _, err := os.Stat(filepath.Join(filepath.Dir(out), "escape")); err == nil {
				t.Fatal("file escaped the output directory")
			}
		})
	}
}

func TestReceiverRejectsBadData(t *testing.T) {
	payload := []byte("hello")
	cases := map[string]func(f *fakeSender){
		"overrun": func(f *fakeSender) {
			f.send(f.lane, protocol.Message{T: protocol.TypeBegin, ID: 0})
			_ = f.lane.Send(append(payload, '!'))
		},
		"data before begin": func(f *fakeSender) {
			_ = f.lane.Send(payload)
		},
		"short file": func(f *fakeSender) {
			f.send(f.lane, protocol.Message{T: protocol.TypeBegin, ID: 0})
			_ = f.lane.Send(payload[:3])
			f.send(f.lane, protocol.Message{T: protocol.TypeEnd, ID: 0, SHA256: sha(payload[:3])})
		},
		"bad checksum": func(f *fakeSender) {
			f.send(f.lane, protocol.Message{T: protocol.TypeBegin, ID: 0})
			_ = f.lane.Send(payload)
			f.send(f.lane, protocol.Message{T: protocol.TypeEnd, ID: 0, SHA256: sha([]byte("other"))})
		},
		"unknown id": func(f *fakeSender) {
			f.send(f.lane, protocol.Message{T: protocol.TypeBegin, ID: 7})
		},
		"unaligned segment": func(f *fakeSender) {
			f.send(f.lane, protocol.Message{T: protocol.TypeBegin, ID: 0, Offset: 2})
		},
		"segment past end": func(f *fakeSender) {
			f.send(f.lane, protocol.Message{T: protocol.TypeBegin, ID: 0, Offset: protocol.SegmentSize})
		},
		"begin while open": func(f *fakeSender) {
			f.send(f.lane, protocol.Message{T: protocol.TypeBegin, ID: 0})
			_ = f.lane.Send(payload[:2])
			f.send(f.lane, protocol.Message{T: protocol.TypeBegin, ID: 0})
		},
		"end for other segment": func(f *fakeSender) {
			f.send(f.lane, protocol.Message{T: protocol.TypeBegin, ID: 0})
			_ = f.lane.Send(payload)
			f.send(f.lane, protocol.Message{T: protocol.TypeEnd, ID: 0, Offset: protocol.SegmentSize, SHA256: sha(payload)})
		},
		"peer offer for connection 0": func(f *fakeSender) {
			_ = f.control.SendText(`{"t":"peer_offer","conn":0,"sdp":"x"}`)
		},
		"garbage peer offer": func(f *fakeSender) {
			f.send(f.control, protocol.Message{T: protocol.TypePeerOffer, Conn: 1, SDP: "not sdp"})
		},
		"binary control": func(f *fakeSender) {
			_ = f.control.Send([]byte{1, 2, 3})
		},
		"candidates before offer": func(f *fakeSender) {
			f.send(f.control, protocol.Message{T: protocol.TypePeerCandidates, Conn: 1, Candidates: []string{testCandidate}})
		},
		"candidates after last": func(f *fakeSender) {
			f.send(f.control, protocol.Message{T: protocol.TypePeerOffer, Conn: 1, SDP: extraOffer(f.t)})
			f.send(f.control, protocol.Message{T: protocol.TypePeerCandidates, Conn: 1, Last: true})
			f.send(f.control, protocol.Message{T: protocol.TypePeerCandidates, Conn: 1, Candidates: []string{testCandidate}})
		},
		"too many candidate messages": func(f *fakeSender) {
			f.send(f.control, protocol.Message{T: protocol.TypePeerOffer, Conn: 1, SDP: extraOffer(f.t)})
			for range protocol.MaxCandidateMessages + 1 {
				f.send(f.control, protocol.Message{T: protocol.TypePeerCandidates, Conn: 1, Candidates: []string{testCandidate}})
			}
		},
		"non-printable candidate": func(f *fakeSender) {
			_ = f.control.SendText(`{"t":"peer_candidates","conn":1,"candidates":["candidate:1 1 udp 1 127.0.0.1 9 typ host\u001b"]}`)
		},
	}
	for name, misbehave := range cases {
		t.Run(name, func(t *testing.T) {
			out := t.TempDir()
			f, result := startFakeSender(t, out, nil)
			f.handshake(oneFile("a.txt", int64(len(payload))))
			f.expect(protocol.TypeAccept)
			misbehave(f)
			err := waitErr(t, result)
			if !errors.Is(err, protocol.ErrProtocol) && !errors.Is(err, ErrChecksumMismatch) {
				t.Fatalf("receiver: %v, want protocol or checksum error", err)
			}
			assertOutput(t, out)
		})
	}
}

func TestReceiverRejectsDataBeforeAccept(t *testing.T) {
	out := t.TempDir()
	release := make(chan struct{})
	f, result := startFakeSender(t, out, func(ctx context.Context, _ protocol.Manifest) (bool, error) {
		select {
		case <-release:
		case <-ctx.Done():
		}
		return true, nil
	})
	f.handshake(oneFile("a.txt", 5))
	f.send(f.lane, protocol.Message{T: protocol.TypeBegin, ID: 0})
	err := waitErr(t, result)
	close(release)
	if !errors.Is(err, protocol.ErrProtocol) {
		t.Fatalf("receiver: %v, want protocol error", err)
	}
	assertOutput(t, out)
}

func TestReceiverVersionMismatch(t *testing.T) {
	out := t.TempDir()
	f, result := startFakeSender(t, out, nil)
	f.send(f.control, protocol.Message{T: protocol.TypeHello, Version: protocol.Version + 1})
	if err := waitErr(t, result); !errors.Is(err, ErrVersionMismatch) {
		t.Fatalf("receiver: %v, want ErrVersionMismatch", err)
	}
	m := f.expect(protocol.TypeError)
	if !bytes.Contains([]byte(m.Reason), []byte("incompatible")) {
		t.Fatalf("error reason = %q", m.Reason)
	}
}

func TestFileNamedLikeStagingDir(t *testing.T) {
	src, out := t.TempDir(), t.TempDir()
	plan, err := PlanPaths(writeFiles(t, src, map[string][]byte{StagingDir: []byte("dotfile")}))
	if err != nil {
		t.Fatal(err)
	}
	res := runPair(t, plan, out, pairConfig{})
	if res.sendErr != nil || res.recvErr != nil {
		t.Fatalf("sender: %v, receiver: %v", res.sendErr, res.recvErr)
	}
	assertOutput(t, out, StagingDir+"-1")
}

func TestReceiverRejectsLaneOnWrongConnection(t *testing.T) {
	out := t.TempDir()
	_, result := startFakeSender(t, out, nil, protocol.LaneLabel(1))
	if err := waitErr(t, result); !errors.Is(err, protocol.ErrProtocol) {
		t.Fatalf("receiver: %v, want protocol error", err)
	}
}

func TestReceiverRejectsPeerOfferBeforeAccept(t *testing.T) {
	out := t.TempDir()
	f, result := startFakeSender(t, out, nil)
	f.send(f.control, protocol.Message{T: protocol.TypeHello, Version: protocol.Version})
	f.expect(protocol.TypeHello)
	f.send(f.control, protocol.Message{T: protocol.TypePeerOffer, Conn: 1, SDP: "v=0"})
	if err := waitErr(t, result); !errors.Is(err, protocol.ErrProtocol) {
		t.Fatalf("receiver: %v, want protocol error", err)
	}
}

// TestLargeFileStriped sends a file of several segments over several
// connections and checks it arrives intact.
func TestLargeFileStriped(t *testing.T) {
	src, out := t.TempDir(), t.TempDir()
	size := 3*protocol.SegmentSize + 12345
	contents := map[string][]byte{"big.bin": randomBytes(size, 42), "small": []byte("s")}
	paths := writeFiles(t, src, contents)
	plan, err := PlanPaths(paths)
	if err != nil {
		t.Fatal(err)
	}
	res := runPair(t, plan, out, pairConfig{lanes: 4})
	if res.sendErr != nil || res.recvErr != nil {
		t.Fatalf("sender: %v, receiver: %v", res.sendErr, res.recvErr)
	}
	assertOutput(t, out, "big.bin", "small")
	for _, p := range paths {
		if digest(t, p) != digest(t, filepath.Join(out, filepath.Base(p))) {
			t.Fatalf("%s differs", filepath.Base(p))
		}
	}
}

// TestReceiverRejectsRepeatedSegment completes the first segment of a
// two-segment file, then begins that same segment again.
func TestReceiverRejectsRepeatedSegment(t *testing.T) {
	out := t.TempDir()
	f, result := startFakeSender(t, out, nil)
	f.handshake(oneFile("two-segments", protocol.SegmentSize+1))
	f.expect(protocol.TypeAccept)
	seg := randomBytes(protocol.SegmentSize, 3)
	f.send(f.lane, protocol.Message{T: protocol.TypeBegin, ID: 0})
	for rest := seg; len(rest) > 0; rest = rest[protocol.ChunkSize:] {
		if err := f.lane.Send(rest[:protocol.ChunkSize]); err != nil {
			t.Fatal(err)
		}
	}
	f.send(f.lane, protocol.Message{T: protocol.TypeEnd, ID: 0, SHA256: sha(seg)})
	f.send(f.lane, protocol.Message{T: protocol.TypeBegin, ID: 0})
	err := waitErr(t, result)
	if !errors.Is(err, protocol.ErrProtocol) || !strings.Contains(err.Error(), "repeated segment") {
		t.Fatalf("receiver: %v, want a repeated-segment protocol error", err)
	}
	assertOutput(t, out)
}
