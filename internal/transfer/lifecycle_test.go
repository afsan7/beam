package transfer

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/afsan7/beam/internal/netconfig"
	"github.com/afsan7/beam/internal/protocol"
	"github.com/afsan7/beam/internal/signaling/memory"
	"github.com/pion/webrtc/v4"
)

// slowReply delays delivery of the receiver's reply to the sender, like a
// person copying it between machines.
type slowReply struct {
	*memory.End
	delay time.Duration
}

func (s slowReply) Receive(ctx context.Context) (webrtc.SessionDescription, error) {
	desc, err := s.End.Receive(ctx)
	if err != nil {
		return desc, err
	}
	select {
	case <-time.After(s.delay):
		return desc, nil
	case <-ctx.Done():
		return desc, ctx.Err()
	}
}

// TestLateReply guards against ICE giving up while a person carries the
// receiver's reply to the sender. pion's default ICE timeouts fail after 30s.
func TestLateReply(t *testing.T) {
	if testing.Short() {
		t.Skip("waits 35s")
	}
	src, out := t.TempDir(), t.TempDir()
	plan, err := PlanPaths(writeFiles(t, src, map[string][]byte{"a": []byte("late")}))
	if err != nil {
		t.Fatal(err)
	}
	a, b := memory.Pair()
	snd := NewSender(plan, SenderOptions{Options: Options{NewPeer: netconfig.Loopback(), Signaler: slowReply{a, 35 * time.Second}}})
	rcv := NewReceiver(ReceiverOptions{Options: Options{NewPeer: netconfig.Loopback(), Signaler: b}, Dir: out, Confirm: acceptAll})
	errs := make(chan error, 2)
	go func() { _, err := snd.Run(context.Background()); errs <- err }()
	go func() { _, err := rcv.Run(context.Background()); errs <- err }()
	for range 2 {
		select {
		case err := <-errs:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(90 * time.Second):
			t.Fatal("timed out")
		}
	}
	assertOutput(t, out, "a")
}

func TestReplyTimeout(t *testing.T) {
	// A sender that never uses the reply: build an offer by hand and stop.
	pc, err := netconfig.Loopback()()
	if err != nil {
		t.Fatal(err)
	}
	defer pc.Close()
	if _, err := pc.CreateDataChannel(protocol.ControlLabel, nil); err != nil {
		t.Fatal(err)
	}
	offer, _ := pc.CreateOffer(nil)
	gathered := webrtc.GatheringCompletePromise(pc)
	_ = pc.SetLocalDescription(offer)
	<-gathered
	a2, b2 := memory.Pair()
	if err := a2.Send(context.Background(), *pc.LocalDescription()); err != nil {
		t.Fatal(err)
	}
	rcv := NewReceiver(ReceiverOptions{
		Options: Options{NewPeer: netconfig.Loopback(), Signaler: b2, ReplyTimeout: 500 * time.Millisecond},
		Dir:     t.TempDir(),
		Confirm: acceptAll,
	})
	start := time.Now()
	_, err = rcv.Run(context.Background())
	if !errors.Is(err, ErrReplyTimeout) {
		t.Fatalf("receiver: %v, want ErrReplyTimeout", err)
	}
	if d := time.Since(start); d > 10*time.Second {
		t.Fatalf("reply timeout took %v", d)
	}
}

type slowFileDone struct{ countingReporter }

func (r *slowFileDone) FileDone(e protocol.Entry, dest string) {
	time.Sleep(200 * time.Millisecond)
	r.countingReporter.FileDone(e, dest)
}

// TestSlowReporterDoesNotBreakCompletion guards against the sender's done
// overtaking the receiver's own record that the last file is complete.
func TestSlowReporterDoesNotBreakCompletion(t *testing.T) {
	src := t.TempDir()
	plan, err := PlanPaths(writeFiles(t, src, map[string][]byte{"a": []byte("1"), "b": []byte("2")}))
	if err != nil {
		t.Fatal(err)
	}
	for range 3 {
		out := t.TempDir()
		res := runPair(t, plan, out, pairConfig{lanes: 1, receiverRep: &slowFileDone{*newCountingReporter()}})
		if res.sendErr != nil || res.recvErr != nil {
			t.Fatalf("sender: %v, receiver: %v", res.sendErr, res.recvErr)
		}
	}
}

func TestDeclineCreatesNothing(t *testing.T) {
	src := t.TempDir()
	out := filepath.Join(t.TempDir(), "not-yet")
	plan, err := PlanPaths(writeFiles(t, src, map[string][]byte{"a": []byte("x")}))
	if err != nil {
		t.Fatal(err)
	}
	res := runPair(t, plan, out, pairConfig{confirm: func(context.Context, protocol.Manifest) (bool, error) { return false, nil }})
	if !errors.Is(res.recvErr, ErrRejected) {
		t.Fatalf("receiver: %v", res.recvErr)
	}
	if _, err := os.Stat(out); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("output directory was created before consent: %v", err)
	}
}

func TestForeignStagingEntryIsLeftAlone(t *testing.T) {
	src := t.TempDir()
	plan, err := PlanPaths(writeFiles(t, src, map[string][]byte{"a": []byte("x")}))
	if err != nil {
		t.Fatal(err)
	}

	t.Run("file", func(t *testing.T) {
		out := t.TempDir()
		staging := filepath.Join(out, StagingDir)
		if err := os.WriteFile(staging, []byte("mine"), 0o600); err != nil {
			t.Fatal(err)
		}
		res := runPair(t, plan, out, pairConfig{})
		if !errors.Is(res.recvErr, errWrite) {
			t.Fatalf("receiver: %v, want a write error", res.recvErr)
		}
		if data, err := os.ReadFile(staging); err != nil || string(data) != "mine" {
			t.Fatalf("user's %s was changed or removed: %q, %v", StagingDir, data, err)
		}
	})

	t.Run("empty directory", func(t *testing.T) {
		out := t.TempDir()
		staging := filepath.Join(out, StagingDir)
		if err := os.Mkdir(staging, 0o755); err != nil {
			t.Fatal(err)
		}
		res := runPair(t, plan, out, pairConfig{})
		if res.sendErr != nil || res.recvErr != nil {
			t.Fatalf("sender: %v, receiver: %v", res.sendErr, res.recvErr)
		}
		if info, err := os.Stat(staging); err != nil || !info.IsDir() {
			t.Fatalf("pre-existing %s directory was removed: %v", StagingDir, err)
		}
	})
}

func TestStoreCreateAfterClose(t *testing.T) {
	out := t.TempDir()
	s := NewStore(out)
	if err := s.Prepare(); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(false); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Create(protocol.Entry{Path: "a"}, "a"); !errors.Is(err, errWrite) {
		t.Fatalf("Create after Close: %v", err)
	}
	assertOutput(t, out)
}

// TestUnansweredExtraConnections checks that a transfer finishes on the
// primary connection when extra connections never come up.
func TestUnansweredExtraConnections(t *testing.T) {
	src, out := t.TempDir(), t.TempDir()
	contents := map[string][]byte{}
	for i := range 8 {
		contents[fmt.Sprintf("f%02d", i)] = randomBytes(1<<20, uint64(i))
	}
	plan, err := PlanPaths(writeFiles(t, src, contents))
	if err != nil {
		t.Fatal(err)
	}
	a, b := memory.Pair()
	snd := NewSender(plan, SenderOptions{Options: Options{NewPeer: netconfig.Loopback(), Signaler: a}, Lanes: 4})
	rcv := NewReceiver(ReceiverOptions{Options: Options{NewPeer: netconfig.Loopback(), Signaler: b}, Dir: out, Confirm: acceptAll})
	rcv.answerDelay = time.Hour // never, in practice; cut short when the session ends
	errs := make(chan error, 2)
	go func() { _, err := rcv.Run(context.Background()); errs <- err }()
	go func() { _, err := snd.Run(context.Background()); errs <- err }()
	for range 2 {
		select {
		case err := <-errs:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(testTimeout):
			t.Fatal("timed out")
		}
	}
	if n := snd.extrasUsed.Load(); n != 0 {
		t.Fatalf("%d extra connections carried data, want 0", n)
	}
	if entries, _ := os.ReadDir(out); len(entries) != len(contents) {
		t.Fatalf("received %d files, want %d", len(entries), len(contents))
	}
}

// TestExtraConnectionsCarryData checks that striping really uses the extra
// connections.
func TestExtraConnectionsCarryData(t *testing.T) {
	src, out := t.TempDir(), t.TempDir()
	plan, err := PlanPaths(writeFiles(t, src, map[string][]byte{"big": randomBytes(6*protocol.SegmentSize, 7)}))
	if err != nil {
		t.Fatal(err)
	}
	a, b := memory.Pair()
	snd := NewSender(plan, SenderOptions{Options: Options{NewPeer: netconfig.Loopback(), Signaler: a}, Lanes: 4})
	rcv := NewReceiver(ReceiverOptions{Options: Options{NewPeer: netconfig.Loopback(), Signaler: b}, Dir: out, Confirm: acceptAll})
	errs := make(chan error, 2)
	go func() { _, err := rcv.Run(context.Background()); errs <- err }()
	go func() { _, err := snd.Run(context.Background()); errs <- err }()
	for range 2 {
		select {
		case err := <-errs:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(testTimeout):
			t.Fatal("timed out")
		}
	}
	if n := snd.extrasUsed.Load(); n == 0 {
		t.Fatal("no extra connection carried data")
	}
}

// TestFinishesPromptly checks that a small transfer does not end with a wait
// for SCTP's delayed acknowledgement (about 200ms) of the last control
// messages: the receiver closes as soon as it has the sender's done.
func TestFinishesPromptly(t *testing.T) {
	if testing.Short() {
		t.Skip("timing test")
	}
	plan, err := PlanPaths(writeFiles(t, t.TempDir(), map[string][]byte{"a": randomBytes(4096, 1)}))
	if err != nil {
		t.Fatal(err)
	}
	// Time only the ending: from the sender hearing the last ack to both
	// sides returning, so slow connection setup (say, under the race
	// detector) does not count.
	var tails []time.Duration
	for range 7 {
		acked := &ackClock{}
		res := runPair(t, plan, t.TempDir(), pairConfig{senderRep: acked})
		if res.sendErr != nil || res.recvErr != nil {
			t.Fatalf("sender: %v, receiver: %v", res.sendErr, res.recvErr)
		}
		tails = append(tails, time.Since(acked.at()))
	}
	// Before the fix about two runs in three ended some 200ms after the last
	// ack, against a few ms after; one slow run is allowed for a busy
	// machine.
	slow := 0
	for _, d := range tails {
		if d > 150*time.Millisecond {
			slow++
		}
	}
	if slow > 1 {
		t.Errorf("%d of %d transfers took over 150ms to end after the last ack: %v", slow, len(tails), tails)
	}
}

// ackClock is a Reporter that notes when the last file was confirmed.
type ackClock struct {
	nopReporter
	mu   sync.Mutex
	last time.Time
}

func (c *ackClock) FileDone(protocol.Entry, string) {
	c.mu.Lock()
	c.last = time.Now()
	c.mu.Unlock()
}

func (c *ackClock) at() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.last
}
