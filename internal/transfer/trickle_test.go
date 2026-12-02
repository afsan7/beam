package transfer

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/afsan7/beam/internal/netconfig"
	"github.com/afsan7/beam/internal/protocol"
	"github.com/pion/webrtc/v4"
)

const testCandidate = "candidate:1 1 udp 2130706431 127.0.0.1 9 typ host"

// extraOffer returns a valid offer for an extra connection.
func extraOffer(t *testing.T) string {
	t.Helper()
	pc, err := netconfig.Loopback()()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pc.Close() })
	if _, err := pc.CreateDataChannel(protocol.LaneLabel(1), nil); err != nil {
		t.Fatal(err)
	}
	offer, err := pc.CreateOffer(nil)
	if err != nil {
		t.Fatal(err)
	}
	return offer.SDP
}

// TestOutboxForwardLimits feeds more candidates than allowed, one at a time,
// and checks the messages stay within the protocol limits, in order, with
// exactly one final message.
func TestOutboxForwardLimits(t *testing.T) {
	o := &outbox{wake: make(chan struct{}, 1)}
	type sent struct {
		candidates []string
		last       bool
	}
	var msgs []sent
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		o.forward(make(chan struct{}), func(c []string, last bool) error {
			msgs = append(msgs, sent{slices.Clone(c), last})
			time.Sleep(time.Millisecond) // let a few pile up
			return nil
		})
	}()
	// More host candidates than allowed, one at a time, then
	// server-reflexive ones, which must still get through.
	var want []string
	for i := range maxHostCandidates + 10 {
		line := testCandidate + " generation " + strconv.Itoa(i)
		if i < maxHostCandidates {
			want = append(want, line)
		}
		o.add(line)
		time.Sleep(200 * time.Microsecond)
	}
	for i := range 20 {
		line := "candidate:2 1 udp 1694498815 203.0.113.7 " + strconv.Itoa(4000+i) + " typ srflx raddr 0.0.0.0 rport 9"
		want = append(want, line)
		o.add(line)
		time.Sleep(time.Millisecond)
	}
	o.finish()
	<-finished

	if len(msgs) > protocol.MaxCandidateMessages {
		t.Fatalf("%d messages, over the limit of %d", len(msgs), protocol.MaxCandidateMessages)
	}
	var got []string
	for i, m := range msgs {
		if len(m.candidates) > protocol.MaxCandidatesPerMessage {
			t.Errorf("message %d has %d candidates", i, len(m.candidates))
		}
		if m.last != (i == len(msgs)-1) {
			t.Errorf("message %d of %d: last = %v", i, len(msgs), m.last)
		}
		got = append(got, m.candidates...)
	}
	if !slices.Equal(got, want) {
		t.Fatalf("sent %d candidates, want the first %d in order", len(got), len(want))
	}
}

func TestSenderCandidateOrder(t *testing.T) {
	newRun := func() *senderRun {
		return &senderRun{
			candidates:     map[int]chan protocol.Message{1: make(chan protocol.Message, protocol.MaxCandidateMessages)},
			answered:       map[int]bool{},
			candidatesDone: map[int]bool{},
			candidateMsgs:  map[int]int{},
		}
	}
	m := protocol.Message{T: protocol.TypePeerCandidates, Conn: 1, Candidates: []string{testCandidate}}

	r := newRun()
	if err := r.deliverCandidates(m); !errors.Is(err, protocol.ErrProtocol) {
		t.Errorf("candidates before the answer: %v", err)
	}
	if err := r.deliverCandidates(protocol.Message{T: protocol.TypePeerCandidates, Conn: 2, Candidates: m.Candidates}); !errors.Is(err, protocol.ErrProtocol) {
		t.Errorf("candidates for an unknown connection: %v", err)
	}
	r.answered[1] = true
	for i := range protocol.MaxCandidateMessages {
		if err := r.deliverCandidates(m); err != nil {
			t.Fatalf("message %d: %v", i, err)
		}
	}
	if err := r.deliverCandidates(m); !errors.Is(err, protocol.ErrProtocol) {
		t.Errorf("one message too many: %v", err)
	}

	r = newRun()
	r.answered[1] = true
	if err := r.deliverCandidates(protocol.Message{T: protocol.TypePeerCandidates, Conn: 1, Last: true}); err != nil {
		t.Fatal(err)
	}
	if err := r.deliverCandidates(m); !errors.Is(err, protocol.ErrProtocol) {
		t.Errorf("candidates after the last: %v", err)
	}
}

// blackHoleSTUN returns a STUN server address that never answers, which
// makes gathering wait for pion's STUN timeout (5s).
func blackHoleSTUN(t *testing.T) string {
	t.Helper()
	conn, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return "stun:" + conn.LocalAddr().String()
}

// TestTrickleConnectsBeforeSlowGathering checks that with trickle a transfer
// does not wait for a STUN server that never answers, and that without it
// (as with copy and paste) it does.
func TestTrickleConnectsBeforeSlowGathering(t *testing.T) {
	newPeer := netconfig.LoopbackWith(netconfig.Config{STUN: []string{blackHoleSTUN(t)}})
	src := t.TempDir()
	if err := os.WriteFile(filepath.Join(src, "f"), []byte("hello"), 0o644); err != nil {
		t.Fatal(err)
	}
	plan, err := PlanPaths([]string{filepath.Join(src, "f")})
	if err != nil {
		t.Fatal(err)
	}
	run := func(noTrickle bool) time.Duration {
		start := time.Now()
		res := runPair(t, plan, t.TempDir(), pairConfig{newPeer: newPeer, noTrickle: noTrickle})
		if res.sendErr != nil || res.recvErr != nil {
			t.Fatalf("trickle=%v: sender: %v, receiver: %v", !noTrickle, res.sendErr, res.recvErr)
		}
		return time.Since(start)
	}
	d := run(false)
	t.Logf("with trickle: %v", d)
	if d > 3*time.Second {
		t.Errorf("with trickle the transfer took %v; it should not wait for STUN", d)
	}
	if testing.Short() {
		return
	}
	d = run(true)
	t.Logf("without trickle: %v", d)
	if d < 4*time.Second {
		t.Errorf("without trickle the transfer took only %v; the test's STUN server is not slowing gathering", d)
	}
}

// TestReceiverTricklesExtraConnection negotiates an extra connection by
// hand: its offer without candidates, then the candidates in a
// peer_candidates message. The receiver must answer at once, also without
// candidates, trickle its own, and accept data on the new lane.
func TestReceiverTricklesExtraConnection(t *testing.T) {
	out := t.TempDir()
	payload := []byte("hello")
	f, result := startFakeSender(t, out, nil)
	f.handshake(oneFile("a.txt", int64(len(payload))))
	f.expect(protocol.TypeAccept)

	pc, err := netconfig.Loopback()()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pc.Close() })
	lane, err := pc.CreateDataChannel(protocol.LaneLabel(1), nil)
	if err != nil {
		t.Fatal(err)
	}
	opened := make(chan struct{})
	lane.OnOpen(func() { close(opened) })
	var mu sync.Mutex
	var local []string
	gathered := make(chan struct{})
	pc.OnICECandidate(func(c *webrtc.ICECandidate) {
		if c == nil {
			close(gathered)
			return
		}
		mu.Lock()
		local = append(local, c.ToJSON().Candidate)
		mu.Unlock()
	})
	offer, err := pc.CreateOffer(nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := pc.SetLocalDescription(offer); err != nil {
		t.Fatal(err)
	}
	f.send(f.control, protocol.Message{T: protocol.TypePeerOffer, Conn: 1, SDP: offer.SDP})

	answer := f.expect(protocol.TypePeerAnswer)
	if strings.Contains(answer.SDP, "a=candidate") {
		t.Error("the answer lists candidates; they should trickle after it")
	}
	if err := pc.SetRemoteDescription(webrtc.SessionDescription{Type: webrtc.SDPTypeAnswer, SDP: answer.SDP}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-gathered:
	case <-time.After(testTimeout):
		t.Fatal("gathering did not finish")
	}
	mu.Lock()
	f.send(f.control, protocol.Message{T: protocol.TypePeerCandidates, Conn: 1, Candidates: local, Last: true})
	mu.Unlock()
	for {
		m := f.expect(protocol.TypePeerCandidates)
		for _, c := range m.Candidates {
			if err := pc.AddICECandidate(webrtc.ICECandidateInit{Candidate: c}); err != nil {
				t.Fatal(err)
			}
		}
		if m.Last {
			break
		}
	}
	select {
	case <-opened:
	case <-time.After(testTimeout):
		t.Fatal("the extra connection's lane did not open")
	}

	f.send(lane, protocol.Message{T: protocol.TypeBegin, ID: 0})
	if err := lane.Send(payload); err != nil {
		t.Fatal(err)
	}
	f.send(lane, protocol.Message{T: protocol.TypeEnd, ID: 0, SHA256: sha(payload)})
	f.expect(protocol.TypeAck)
	f.send(f.control, protocol.Message{T: protocol.TypeDone})
	if err := waitErr(t, result); err != nil {
		t.Fatal(err)
	}
	assertOutput(t, out, "a.txt")
}

// TestTrickleCancel checks that a session ended while candidates are still
// being gathered shuts down cleanly (goleak checks for strays).
func TestTrickleCancel(t *testing.T) {
	newPeer := netconfig.LoopbackWith(netconfig.Config{STUN: []string{blackHoleSTUN(t)}})
	src := t.TempDir()
	if err := os.WriteFile(filepath.Join(src, "f"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	plan, err := PlanPaths([]string{filepath.Join(src, "f")})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	res := runPair(t, plan, t.TempDir(), pairConfig{newPeer: newPeer, senderCtx: ctx, confirm: func(ctx context.Context, _ protocol.Manifest) (bool, error) {
		<-ctx.Done()
		return false, ctx.Err()
	}})
	if res.sendErr == nil || res.recvErr == nil {
		t.Fatalf("sender: %v, receiver: %v; want both to fail", res.sendErr, res.recvErr)
	}
}
