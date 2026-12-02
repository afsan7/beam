package rendezvous

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	mrand "math/rand/v2"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"
)

// ServerOptions configure a Server. Zero values take the defaults.
type ServerOptions struct {
	// WaitTimeout is how long a code waits for its receiver. Default 30m.
	WaitTimeout time.Duration
	// PairTimeout bounds a paired session; signaling takes seconds. Default 2m.
	PairTimeout time.Duration
	// MaxWaiting bounds codes waiting at once. Default 10000.
	MaxWaiting int
	// MaxConns bounds open WebSocket connections. Default 4000.
	MaxConns int
	// PerMinute bounds new connections per client (an IPv4 address or an
	// IPv6 /64). Default 60.
	PerMinute int
	// LocalHostsOnly lets only clients on this computer (loopback) open
	// codes or wait at a mailbox; others may only join. Beam sets it when it
	// runs a server for the local network inside a transfer.
	LocalHostsOnly bool
	// TrustProxy takes the client address from the last X-Forwarded-For
	// entry, as appended by a reverse proxy in front of the server.
	TrustProxy bool
	// Logf, if set, receives one line per notable event (never message
	// contents, which are encrypted anyway).
	Logf func(format string, args ...any)

	// relay, if set, may rewrite relayed bodies (tests only).
	relay func([]byte) []byte
}

// Server pairs Beam peers by nameplate and relays their messages. It never
// sees codes or plaintext: only nameplates and encrypted bodies.
type Server struct {
	opts ServerOptions

	mu        sync.Mutex
	waiting   map[int]*room
	meeting   map[string]*room // saved pairs waiting at a mailbox
	recent    []spent          // spent nameplates, oldest first
	recentSet map[int]int      // how many times each is in recent
	lastSweep time.Time        // of the rate limiter
	clients   map[string]*bucket
	conns     int
}

// spent is a released nameplate and when it was released.
type spent struct {
	n  int
	at time.Time
}

// A spent nameplate is held back for quarantine, so a stale or mistyped code
// cannot land on, and burn, someone else's new code. At most maxRecent are
// held back, so nobody can lock up the number space; above about 2000 codes
// per half hour the hold-back is correspondingly shorter.
const (
	quarantine = 30 * time.Minute
	maxRecent  = 2000
)

// keepalive is how often a waiting host is pinged, so proxies and NATs do
// not drop a quiet connection.
const keepalive = 25 * time.Second

// conn is a client connection and the frames read from it. Only pump reads
// the connection.
type conn struct {
	c  *websocket.Conn
	in <-chan frame
}

// room is one code: its host, and the guest once one joins.
type room struct {
	role    string        // at a mailbox, the waiting side's role
	guest   chan conn     // receives the guest, at most once
	done    chan struct{} // closed when the host's handler returns
	relayed bool          // set by the host before done closes
}

type bucket struct {
	tokens float64
	last   time.Time
}

// NewServer returns a Server; serve it with net/http.
func NewServer(opts ServerOptions) *Server {
	if opts.WaitTimeout <= 0 {
		opts.WaitTimeout = 30 * time.Minute
	}
	if opts.PairTimeout <= 0 {
		opts.PairTimeout = 2 * time.Minute
	}
	if opts.MaxConns <= 0 {
		opts.MaxConns = 4000
	}
	if opts.MaxWaiting <= 0 {
		opts.MaxWaiting = 10000
	}
	if opts.PerMinute <= 0 {
		opts.PerMinute = 60
	}
	return &Server{opts: opts, waiting: map[int]*room{}, meeting: map[string]*room{}, recentSet: map[int]int{}, clients: map[string]*bucket{}}
}

func (s *Server) logf(format string, args ...any) {
	if s.opts.Logf != nil {
		s.opts.Logf(format, args...)
	}
}

// ServeHTTP accepts WebSocket connections on any path; plain requests get a
// short description.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if !s.allow(s.clientKey(r)) {
		http.Error(w, "too many requests", http.StatusTooManyRequests)
		return
	}
	if r.Header.Get("Upgrade") == "" {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.Header().Set("Connection", "close")
		fmt.Fprintln(w, "Beam pairing server. Point beam at this address with --server.")
		return
	}
	if !s.admit() {
		http.Error(w, "the server is busy; try again later", http.StatusServiceUnavailable)
		return
	}
	defer s.leave()
	c, err := websocket.Accept(w, r, nil)
	if err != nil {
		return
	}
	defer c.CloseNow()
	c.SetReadLimit(maxFrame)

	ctx := r.Context()
	in := pump(ctx, c)
	var first frame
	select {
	case f, ok := <-in:
		if !ok {
			return
		}
		first = f
	case <-time.After(30 * time.Second):
		return
	}
	if first.Version != Version {
		s.fail(ctx, c, errVersion, fmt.Sprintf("this server speaks rendezvous protocol %d; update Beam", Version))
		return
	}
	mayHost := !s.opts.LocalHostsOnly || loopback(r.RemoteAddr)
	switch first.Op {
	case opOpen:
		if !mayHost {
			s.fail(ctx, c, errRequest, "this server only opens codes for its own computer")
			return
		}
		s.host(ctx, conn{c, in})
	case opJoin:
		s.join(ctx, conn{c, in}, first.Nameplate)
	case opMeet:
		s.meet(ctx, conn{c, in}, first.Mailbox, first.Role, mayHost)
	default:
		s.fail(ctx, c, errRequest, "unexpected request")
	}
}

// host keeps a new code open until its receiver joins, then relays.
func (s *Server) host(ctx context.Context, h conn) {
	rm := &room{guest: make(chan conn, 1), done: make(chan struct{})}
	defer close(rm.done)
	n, err := s.allocate(rm)
	if err != nil {
		s.fail(ctx, h.c, errBusy, err.Error())
		return
	}
	defer s.release(n, rm)
	if write(ctx, h.c, frame{Op: opOpened, Nameplate: n}) != nil {
		return
	}
	s.logf("code %d opened", n)
	s.await(ctx, h, rm, func() bool { return s.claimed(n, rm) }, fmt.Sprintf("code %d", n), "the code expired before anyone used it")
}

// await keeps host h waiting in room rm until a guest arrives, then
// relays. On timeout, claimed reports whether a guest took the room just
// now (and otherwise withdraws it); expired tells the host why it waited
// in vain.
func (s *Server) await(ctx context.Context, h conn, rm *room, claimed func() bool, name, expired string) {
	timer := time.NewTimer(s.opts.WaitTimeout)
	defer timer.Stop()
	ping := time.NewTicker(keepalive)
	defer ping.Stop()
	for {
		select {
		case g := <-rm.guest:
			s.logf("%s paired", name)
			rm.relayed = true
			s.relay(ctx, h, g)
			return
		case <-h.in: // the host sent something early, or left
			return
		case <-ping.C:
			// Any traffic keeps proxies and NATs from closing the
			// connection; the pong is read by pump, if it comes.
			pctx, cancel := context.WithTimeout(ctx, 10*time.Second)
			_ = h.c.Ping(pctx)
			cancel()
		case <-timer.C:
			if claimed() {
				continue // a guest joined just now and is on the way
			}
			s.fail(ctx, h.c, errExpired, expired)
			s.logf("%s expired", name)
			return
		case <-ctx.Done():
			return
		}
	}
}

// join pairs a receiver with the code's host and waits for the session.
func (s *Server) join(ctx context.Context, g conn, n int) {
	s.mu.Lock()
	rm := s.waiting[n]
	if rm != nil {
		delete(s.waiting, n) // one join per code, right or wrong
		s.holdBack(n)
	}
	s.mu.Unlock()
	if rm == nil {
		s.fail(ctx, g.c, errUnknownCode, "no such code: it may have expired or already been used")
		return
	}
	s.enter(ctx, g, rm, "the sender left before you joined")
}

// enter hands guest g to room rm and waits for the session to end.
func (s *Server) enter(ctx context.Context, g conn, rm *room, gone string) {
	rm.guest <- g // buffered, and only one guest can reach a room
	select {
	case <-rm.done:
		if !rm.relayed {
			s.fail(ctx, g.c, errUnknownCode, gone)
		}
	case <-ctx.Done():
	}
}

// meet brings together the two devices of a saved pair at mailbox id: the
// first to arrive waits, and the second joins it if it has the other role
// (a sender meets only a receiver). Ids come from secrets only the pair
// knows, so no quarantine is needed, and a mailbox is free again once its
// session ends.
func (s *Server) meet(ctx context.Context, c conn, id, role string, mayHost bool) {
	if !validMailbox(id) || (role != roleSend && role != roleReceive) {
		s.fail(ctx, c.c, errRequest, "invalid mailbox or role")
		return
	}
	s.mu.Lock()
	rm := s.meeting[id]
	hosting := false
	switch {
	case rm != nil && rm.role == role:
		s.mu.Unlock()
		s.fail(ctx, c.c, errBusy, "someone with the same role is already waiting there")
		return
	case rm != nil:
		delete(s.meeting, id)
	case !mayHost:
	case len(s.waiting)+len(s.meeting) >= s.opts.MaxWaiting:
		s.mu.Unlock()
		s.fail(ctx, c.c, errBusy, "the server is busy; try again later")
		return
	default:
		rm = &room{role: role, guest: make(chan conn, 1), done: make(chan struct{})}
		s.meeting[id] = rm
		hosting = true
	}
	s.mu.Unlock()
	if rm == nil {
		s.fail(ctx, c.c, errUnknownCode, "the other device is not waiting")
		return
	}
	if !hosting {
		s.enter(ctx, c, rm, "the other device left before you arrived")
		return
	}
	defer close(rm.done)
	withdraw := func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.meeting[id] == rm {
			delete(s.meeting, id)
			return false
		}
		return true
	}
	defer withdraw()
	if write(ctx, c.c, frame{Op: opOpened, Mailbox: id}) != nil {
		return
	}
	s.await(ctx, c, rm, withdraw, "a mailbox", "the other device did not come before the wait ran out")
}

// claimed reports whether a receiver has taken room rm (so it is no longer
// waiting under nameplate n); if not, it stops anyone from taking it.
func (s *Server) claimed(n int, rm *room) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.waiting[n] == rm {
		delete(s.waiting, n)
		s.holdBack(n)
		return false
	}
	return true
}

// relay forwards messages both ways until either side leaves, a limit is
// hit, or the session times out.
func (s *Server) relay(ctx context.Context, h, g conn) {
	ctx, cancel := context.WithTimeout(ctx, s.opts.PairTimeout)
	defer cancel()
	defer g.c.CloseNow()
	for _, c := range []*websocket.Conn{h.c, g.c} {
		if write(ctx, c, frame{Op: opPaired}) != nil {
			return
		}
	}
	count := 0
	for {
		var f frame
		var ok bool
		var to *websocket.Conn
		select {
		case f, ok = <-h.in:
			to = g.c
		case f, ok = <-g.in:
			to = h.c
		case <-ctx.Done():
			return
		}
		if !ok {
			return
		}
		count++
		if f.Op != opMsg || len(f.Body) > MaxBody || count > MaxMessages {
			return
		}
		body := f.Body
		if s.opts.relay != nil {
			body = s.opts.relay(body)
		}
		if write(ctx, to, frame{Op: opMsg, Body: body}) != nil {
			return
		}
	}
}

// allocate assigns a random free nameplate that has not been used
// recently. Numbers stay short (two digits) while the server is quiet.
func (s *Server) allocate(rm *room) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.waiting)+len(s.meeting) >= s.opts.MaxWaiting {
		return 0, errors.New("the server is busy; try again later")
	}
	s.expire(time.Now())
	taken := func(n int) bool { return s.waiting[n] != nil || s.recentSet[n] > 0 }
	busy := len(s.waiting) + len(s.recentSet)
	for _, limit := range []int{99, 9999, maxNameplate} {
		if busy > limit/3 {
			continue // keep collisions rare
		}
		for range 64 {
			if n := mrand.IntN(limit) + 1; !taken(n) {
				s.waiting[n] = rm
				return n, nil
			}
		}
	}
	for n := 1; n <= maxNameplate; n++ {
		if !taken(n) {
			s.waiting[n] = rm
			return n, nil
		}
	}
	return 0, errors.New("the server is busy; try again later")
}

// release frees a nameplate and holds it back from reuse for a while.
func (s *Server) release(n int, rm *room) {
	s.mu.Lock()
	if s.waiting[n] == rm {
		delete(s.waiting, n)
		s.holdBack(n)
	}
	s.mu.Unlock()
}

// holdBack quarantines n. Callers hold s.mu.
func (s *Server) holdBack(n int) {
	s.recent = append(s.recent, spent{n, time.Now()})
	s.recentSet[n]++
	if len(s.recent) > maxRecent {
		s.forget()
	}
}

// expire drops quarantined nameplates older than quarantine. Callers hold
// s.mu. The queue is in time order, so this stops at the first fresh one.
func (s *Server) expire(now time.Time) {
	for len(s.recent) > 0 && now.Sub(s.recent[0].at) > quarantine {
		s.forget()
	}
}

func (s *Server) forget() {
	n := s.recent[0].n
	s.recent = s.recent[1:]
	if s.recentSet[n]--; s.recentSet[n] <= 0 {
		delete(s.recentSet, n)
	}
}

func (s *Server) admit() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.conns >= s.opts.MaxConns {
		return false
	}
	s.conns++
	return true
}

func (s *Server) leave() {
	s.mu.Lock()
	s.conns--
	s.mu.Unlock()
}

func (s *Server) fail(ctx context.Context, c *websocket.Conn, code, reason string) {
	_ = write(ctx, c, frame{Op: opError, Code: code, Reason: reason})
	_ = c.Close(websocket.StatusPolicyViolation, "")
}

// allow applies a per-IP token bucket.
func (s *Server) allow(ip string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	rate := float64(s.opts.PerMinute) / 60
	b := s.clients[ip]
	if b == nil {
		if len(s.clients) >= maxClients && now.Sub(s.lastSweep) > time.Second {
			// Forget only clients whose allowance has fully refilled:
			// they carry no state, so nobody gains by being forgotten.
			s.lastSweep = now
			for k, v := range s.clients {
				if v.tokens+now.Sub(v.last).Seconds()*rate >= float64(s.opts.PerMinute) {
					delete(s.clients, k)
				}
			}
		}
		if len(s.clients) >= maxClients {
			// Still full of active clients: forget a random sample rather
			// than refuse newcomers, so nobody can lock others out.
			i := 0
			for k := range s.clients {
				if i++; i > maxClients/100 {
					break
				}
				delete(s.clients, k)
			}
		}
		b = &bucket{tokens: float64(s.opts.PerMinute), last: now}
		s.clients[ip] = b
	}
	b.tokens = min(float64(s.opts.PerMinute), b.tokens+now.Sub(b.last).Seconds()*rate)
	b.last = now
	if b.tokens < 1 {
		return false
	}
	b.tokens--
	return true
}

// loopback reports whether a request's remote address is on this computer.
// It ignores proxy headers: only the connection's own address counts.
func loopback(remote string) bool {
	ip := parseIP(remote)
	return ip != nil && ip.IsLoopback()
}

// parseIP accepts "1.2.3.4", "1.2.3.4:5", "[::1]" and "[::1]:5".
func parseIP(s string) net.IP {
	if host, _, err := net.SplitHostPort(s); err == nil {
		s = host
	}
	return net.ParseIP(strings.Trim(s, "[]"))
}

// maxClients bounds the rate limiter's memory.
const maxClients = 50000

// clientKey identifies a client for rate limiting: its IPv4 address or IPv6
// /64, taken from the proxy's X-Forwarded-For entry when TrustProxy is set.
func (s *Server) clientKey(r *http.Request) string {
	addr := r.RemoteAddr
	if host, _, err := net.SplitHostPort(addr); err == nil {
		addr = host
	}
	if s.opts.TrustProxy {
		if xff := r.Header.Values("X-Forwarded-For"); len(xff) > 0 {
			parts := strings.Split(xff[len(xff)-1], ",")
			entry := strings.TrimSpace(parts[len(parts)-1])
			if ip := parseIP(entry); ip != nil {
				addr = ip.String()
			} else if entry != "" {
				// Not an address, but still this client's identity from
				// the proxy; better than sharing the proxy's own bucket.
				return "xff:" + entry[:min(len(entry), 64)]
			}
		}
	}
	ip := net.ParseIP(addr)
	switch {
	case ip == nil:
		return addr
	case ip.To4() != nil:
		return ip.String()
	}
	return ip.Mask(net.CIDRMask(64, 128)).String() + "/64"
}

// pump reads frames from c until it fails, then closes the channel.
func pump(ctx context.Context, c *websocket.Conn) <-chan frame {
	out := make(chan frame)
	go func() {
		defer close(out)
		for {
			_, data, err := c.Read(ctx)
			if err != nil {
				return
			}
			var f frame
			if json.Unmarshal(data, &f) != nil {
				return
			}
			select {
			case out <- f:
			case <-ctx.Done():
				return
			}
		}
	}()
	return out
}

func write(ctx context.Context, c *websocket.Conn, f frame) error {
	data, err := json.Marshal(f)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	return c.Write(ctx, websocket.MessageText, data)
}
