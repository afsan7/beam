package lan

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"slices"
	"sync"
	"time"

	"golang.org/x/net/ipv4"
)

var (
	localhost       = netip.AddrFrom4([4]byte{127, 0, 0, 1})
	errNoInterfaces = errors.New("no network interface can reach the local network")
)

// Announce sends a until ctx is done. It returns ctx's error, or an error if
// no announcement could be sent at all (e.g. no usable interface).
//
// Each round goes to the multicast group on every suitable interface and to
// each interface's directed broadcast address. Interfaces are listed again
// every round, so a network that comes up later is used; a failing
// interface is skipped.
func Announce(ctx context.Context, a Announcement, opts Options) error {
	an, err := Start(ctx, a, opts)
	if err != nil {
		return err
	}
	return an.Wait()
}

// Announcer is an announcement being repeated in the background.
type Announcer struct {
	done chan struct{}
	err  error
}

// Wait waits for the announcer to stop, when its context is done, and
// returns the context's error.
func (an *Announcer) Wait() error {
	<-an.done
	return an.err
}

// Start sends a's first round of announcements before it returns, and
// fails if that reached no interface, so a caller can report the problem
// before telling anyone to look for it. It then repeats a in the background,
// as Announce does, until ctx is done.
func Start(ctx context.Context, a Announcement, opts Options) (*Announcer, error) {
	if err := a.Validate(); err != nil {
		return nil, err
	}
	port, err := opts.port()
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	var encode func() []byte
	if a.Nameplate != 0 {
		id := make([]byte, idSize)
		rand.Read(id) // never fails
		b := encodeCode(a.Port, a.Nameplate, id)
		encode = func() []byte { return b }
	} else {
		// Copy the keys: the caller may reuse its slices while we run.
		keys := make([][]byte, len(a.Keys))
		for i, k := range a.Keys {
			keys[i] = bytes.Clone(k)
		}
		encode = func() []byte { return encodeMailbox(a.Port, keys) }
	}

	s, err := newSender(opts.Loopback, port)
	if err != nil {
		return nil, err
	}
	start := time.Now()
	if sent, err := s.send(encode); sent == 0 {
		s.conn.Close()
		return nil, fmt.Errorf("lan: could not announce on the local network: %w", err)
	}
	// Answer queries with an extra round. If the query port cannot be
	// opened (in loopback mode only one announcer may own it), finders
	// still hear the scheduled rounds.
	queries := make(chan struct{}, 1)
	qctx, stopQueries := context.WithCancel(ctx)
	var qwg sync.WaitGroup
	if qport, err := opts.queryPort(); err == nil {
		qopts := opts
		qopts.Port = qport
		// Never take the port for ourselves: finders on this machine need it.
		if ql, err := listenShared(qctx, qopts); err == nil {
			qwg.Go(func() {
				defer ql.close()
				for {
					p, _, err := ql.next(qctx)
					if err != nil {
						return
					}
					if p.Query {
						select {
						case queries <- struct{}{}:
						default:
						}
					}
				}
			})
		}
	}
	an := &Announcer{done: make(chan struct{})}
	go func() {
		defer close(an.done)
		defer s.conn.Close()
		defer qwg.Wait()
		defer stopQueries()
		last := time.Now()
		t := time.NewTimer(opts.delay(0))
		defer t.Stop()
		// A query that comes too soon after a round is answered once the
		// gap has passed, by answer.
		answer := time.NewTimer(time.Hour)
		answer.Stop()
		defer answer.Stop()
		pending := false
		for {
			select {
			case <-ctx.Done():
				an.err = ctx.Err()
				return
			case <-t.C:
			case <-queries:
				// At most one round per queryGap answers queries, so they
				// cannot make an announcer flood the network.
				if wait := queryGap - time.Since(last); wait > 0 {
					if !pending {
						pending = true
						answer.Reset(wait)
					}
					continue
				}
			case <-answer.C:
			}
			pending = false
			answer.Stop()
			_, _ = s.send(encode) // later rounds skip what fails
			last = time.Now()
			// Whatever sent this round, the next scheduled one counts from
			// it, so two rounds never go out back to back.
			t.Reset(opts.delay(time.Since(start)))
		}
	}()
	return an, nil
}

// queryGap is the least time between a round and one sent in answer to a
// query.
const queryGap = 200 * time.Millisecond

// sender owns the socket announcements leave from.
type sender struct {
	conn *net.UDPConn
	pc   *ipv4.PacketConn // nil in loopback mode
	port int              // discovery port
}

func newSender(loopback bool, port int) (*sender, error) {
	if loopback {
		c, err := net.ListenUDP("udp4", &net.UDPAddr{IP: localhost.AsSlice()})
		if err != nil {
			return nil, fmt.Errorf("lan: %w", err)
		}
		return &sender{conn: c, port: port}, nil
	}
	// Go enables SO_BROADCAST on every UDP socket, so this one socket can
	// send both multicast and directed broadcasts.
	c, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4zero})
	if err != nil {
		return nil, fmt.Errorf("lan: %w", err)
	}
	pc := ipv4.NewPacketConn(c)
	// TTL 1 keeps announcements on the local link: for multicast it is
	// usually the default already, and for directed broadcasts it stops a
	// router configured to forward them.
	if err := errors.Join(pc.SetMulticastTTL(1), pc.SetTTL(1)); err != nil {
		c.Close()
		return nil, fmt.Errorf("lan: limit announcements to the local network: %w", err)
	}
	// Let finders on this machine hear multicast announcements too. Failure
	// only affects them, and broadcasts may still reach them.
	_ = pc.SetMulticastLoopback(true)
	return &sender{conn: c, pc: pc, port: port}, nil
}

// send sends one round of announcements and returns how many datagrams went
// out, and the last error.
func (s *sender) send(encode func() []byte) (int, error) {
	if s.pc == nil {
		if _, err := s.conn.WriteToUDPAddrPort(encode(), netip.AddrPortFrom(localhost, uint16(s.port))); err != nil {
			return 0, err
		}
		return 1, nil
	}
	ifs, err := interfaces()
	if err != nil {
		return 0, err
	}
	sent, last := 0, errNoInterfaces
	write := func(dst netip.Addr) {
		if _, err := s.conn.WriteToUDPAddrPort(encode(), netip.AddrPortFrom(dst, uint16(s.port))); err != nil {
			last = err
			return
		}
		sent++
	}
	for _, ifi := range ifs {
		if err := s.pc.SetMulticastInterface(&ifi.Interface); err != nil {
			last = err
		} else {
			write(group)
		}
		for _, b := range ifi.broadcasts {
			write(b)
		}
	}
	return sent, last
}

// iface is a network interface announcements can use.
type iface struct {
	net.Interface
	// broadcasts are the directed broadcast addresses of its IPv4 subnets.
	broadcasts []netip.Addr
}

// interfaces lists the interfaces that are up, multicast-capable, and have
// an IPv4 address. Loopback is left out (multicast loopback covers this
// machine) and so are point-to-point links such as VPN tunnels, which do not
// lead to the local network.
func interfaces() ([]iface, error) {
	all, err := net.Interfaces()
	if err != nil {
		return nil, err
	}
	var out []iface
	for _, ifi := range all {
		if ifi.Flags&net.FlagUp == 0 || ifi.Flags&net.FlagMulticast == 0 ||
			ifi.Flags&(net.FlagLoopback|net.FlagPointToPoint) != 0 {
			continue
		}
		addrs, err := ifi.Addrs()
		if err != nil {
			continue
		}
		has := false
		var broadcasts []netip.Addr
		for _, a := range addrs {
			n, ok := a.(*net.IPNet)
			if !ok {
				continue
			}
			ip, mask := n.IP.To4(), n.Mask
			if len(mask) == net.IPv6len {
				mask = mask[12:]
			}
			if ip == nil || len(mask) != net.IPv4len {
				continue
			}
			has = true
			// /31 and /32 subnets have no broadcast address.
			if ones, _ := mask.Size(); ones >= 31 || ifi.Flags&net.FlagBroadcast == 0 {
				continue
			}
			var b [4]byte
			for i := range b {
				b[i] = ip[i] | ^mask[i]
			}
			if bc := netip.AddrFrom4(b); !slices.Contains(broadcasts, bc) {
				broadcasts = append(broadcasts, bc)
			}
		}
		if has {
			out = append(out, iface{Interface: ifi, broadcasts: broadcasts})
		}
	}
	return out, nil
}
