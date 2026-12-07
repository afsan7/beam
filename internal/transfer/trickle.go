package transfer

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/afsan7/beam/internal/protocol"
	"github.com/pion/webrtc/v4"
)

// Trickler is a Signaler that can also carry ICE candidates after the
// session description ("trickle ICE"). With one, each side sends its
// description at once and its candidates as they are found, so the
// connection can start on the first usable address instead of waiting for
// every STUN server and relay to answer. A Signaler that is not a Trickler
// (such as copy and paste, where each side pastes once) gets descriptions
// that already list every candidate gathered within gatherTimeout.
//
// Candidates are candidate lines as in SDP ("candidate:..."). Each side
// sends at most protocol.MaxCandidateMessages messages of at most
// protocol.MaxCandidatesPerMessage candidates, after its description; last
// marks the final one. Implementations need not deliver anything after the
// connection is up, and may fail ReceiveCandidates once the signaling path
// closes.
type Trickler interface {
	Signaler
	SendCandidates(ctx context.Context, candidates []string, last bool) error
	ReceiveCandidates(ctx context.Context) (candidates []string, last bool, err error)
}

// outbox collects a peer connection's local candidates as ICE finds them,
// until they can be sent.
type outbox struct {
	mu    sync.Mutex
	queue []string
	total int // candidates queued so far, sent or not
	hosts int // how many of them are host candidates
	done  bool
	wake  chan struct{}
}

// Trickle tuning. Host candidates may fill all but one message's worth of
// protocol.MaxCandidates, so the server-reflexive and relay candidates that
// get through NAT, which arrive after them, are never crowded out by a
// machine with many interfaces. ICE reports candidates one at a time, so
// forward waits trickleBatch after the first of a burst to send it as one
// message rather than spending the message budget on single candidates.
const (
	maxHostCandidates = protocol.MaxCandidates - protocol.MaxCandidatesPerMessage
	trickleBatch      = 20 * time.Millisecond
)

// newOutbox starts collecting pc's candidates. Call it before
// SetLocalDescription, which starts gathering.
func newOutbox(pc *webrtc.PeerConnection) *outbox {
	o := &outbox{wake: make(chan struct{}, 1)}
	pc.OnICECandidate(func(c *webrtc.ICECandidate) {
		if c == nil {
			o.finish()
		} else {
			o.add(c.ToJSON().Candidate)
		}
	})
	return o
}

// add queues one candidate line. It drops lines the peer would not accept,
// and candidates beyond protocol.MaxCandidates (or maxHostCandidates).
func (o *outbox) add(line string) {
	host := strings.Contains(line, " typ host")
	o.mu.Lock()
	if o.total < protocol.MaxCandidates && (!host || o.hosts < maxHostCandidates) &&
		line != "candidate:" && protocol.ValidCandidates([]string{line}) == nil {
		o.queue = append(o.queue, line)
		o.total++
		if host {
			o.hosts++
		}
	}
	o.mu.Unlock()
	o.signal()
}

// finish records that gathering has ended.
func (o *outbox) finish() {
	o.mu.Lock()
	o.done = true
	o.mu.Unlock()
	o.signal()
}

func (o *outbox) signal() {
	select {
	case o.wake <- struct{}{}:
	default:
	}
}

// forward sends collected candidates with send as they arrive, until
// gathering finishes, gatherTimeout passes, or done closes. The final
// message is marked last. It never sends more than
// protocol.MaxCandidateMessages messages: once only enough remain for the
// final flush, it holds new candidates back for it.
func (o *outbox) forward(done <-chan struct{}, send func(candidates []string, last bool) error) {
	deadline := time.NewTimer(gatherTimeout)
	defer deadline.Stop()
	// The final flush needs at most this many messages.
	reserve := (protocol.MaxCandidates + protocol.MaxCandidatesPerMessage - 1) / protocol.MaxCandidatesPerMessage
	sent := 0
	for {
		final := false
		select {
		case <-o.wake:
		case <-deadline.C:
			final = true
		case <-done:
			return
		}
		if !final {
			// Let the rest of this burst arrive.
			batch := time.NewTimer(trickleBatch)
			select {
			case <-batch.C:
			case <-deadline.C:
				final = true
			case <-done:
				batch.Stop()
				return
			}
			batch.Stop()
		}
		o.mu.Lock()
		final = final || o.done
		var batch []string
		if final || sent+1 <= protocol.MaxCandidateMessages-reserve {
			n := len(o.queue)
			if !final {
				n = min(n, protocol.MaxCandidatesPerMessage)
			}
			batch = o.queue[:n:n]
			o.queue = o.queue[n:]
		}
		o.mu.Unlock()
		if !final {
			if len(batch) == 0 {
				continue
			}
			if send(batch, false) != nil {
				return
			}
			sent++
			o.signal() // more may be waiting beyond one message's worth
			continue
		}
		for {
			n := min(len(batch), protocol.MaxCandidatesPerMessage)
			last := n == len(batch)
			if send(batch[:n], last) != nil || last {
				return
			}
			batch = batch[n:]
		}
	}
}

// addCandidates adds the peer's candidates to pc. A line pion cannot use is
// skipped: one bad address is no reason to give up on the others.
func addCandidates(pc *webrtc.PeerConnection, candidates []string) {
	if protocol.ValidCandidates(candidates) != nil {
		return
	}
	for _, c := range candidates {
		_ = pc.AddICECandidate(webrtc.ICECandidateInit{Candidate: c})
	}
}

// receiveCandidates adds the peer's trickled candidates to pc until its last
// message, the message limit, or the end of the session or of signaling.
// Call it after setting the remote description.
func (s *session) receiveCandidates(t Trickler, pc *webrtc.PeerConnection) {
	for range protocol.MaxCandidateMessages {
		candidates, last, err := t.ReceiveCandidates(s.ctx)
		if err != nil {
			return
		}
		addCandidates(pc, candidates)
		if last {
			return
		}
	}
}

// describe sets desc as pc's local description and returns what to send the
// peer. Without trickle, that waits (bounded) for gathering and returns the
// description listing the candidates found. With trickle, it returns desc
// as it is, at once, and a function to call once the description is sent,
// which forwards candidates as they are found (run it in a tracked
// goroutine).
func (s *session) describe(pc *webrtc.PeerConnection, desc webrtc.SessionDescription, trickle bool, send func([]string, bool) error) (webrtc.SessionDescription, func(), error) {
	if !trickle {
		if err := s.gather(pc, desc); err != nil {
			return desc, nil, err
		}
		return *pc.LocalDescription(), func() {}, nil
	}
	out := newOutbox(pc)
	if err := pc.SetLocalDescription(desc); err != nil {
		return desc, nil, fmt.Errorf("setting local description: %w", err)
	}
	return desc, func() { out.forward(s.done, send) }, nil
}
