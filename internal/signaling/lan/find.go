package lan

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"os"
	"sync"
	"time"

	"golang.org/x/net/ipv4"
)

// rejoinInterval is how often a finder joins the multicast group on
// interfaces that appeared (or failed to join) since it started.
const rejoinInterval = 2 * time.Second

// FindCode waits for an announcement of nameplate and returns the address to
// dial: the announcing host's IP (the packet's source) and the announced
// port.
//
// After the first match it keeps listening for a short window and returns
// ErrAmbiguous if a different announcer offers the same nameplate. The same
// announcer heard again, even from another of its addresses, is not
// ambiguous.
func FindCode(ctx context.Context, nameplate int, opts Options) (netip.AddrPort, error) {
	if nameplate < 1 || nameplate > maxNameplate {
		return netip.AddrPort{}, fmt.Errorf("lan: nameplate %d is out of range", nameplate)
	}
	l, err := listen(ctx, opts)
	if err != nil {
		return netip.AddrPort{}, err
	}
	defer l.close()
	defer ask(ctx, opts)()

	var (
		found netip.AddrPort
		id    []byte // the first match's announcer
	)
	for {
		p, addr, err := l.next(ctx)
		if err != nil {
			if id != nil && errors.Is(err, os.ErrDeadlineExceeded) {
				return found, nil // the window passed with no competitor
			}
			return netip.AddrPort{}, err
		}
		if p.Query || p.Code != nameplate {
			continue
		}
		switch {
		case id == nil:
			found, id = addr, p.ID
			// A read deadline ends the window even if packets keep coming.
			if err := l.conn.SetReadDeadline(time.Now().Add(ambiguityWindow)); err != nil {
				return netip.AddrPort{}, fmt.Errorf("lan: %w", err)
			}
		case !bytes.Equal(p.ID, id) || addr.Port() != found.Port():
			return netip.AddrPort{}, ErrAmbiguous
		}
	}
}

// FindMailbox waits for an announcement carrying a tag for key, and returns
// the address to dial for the first one.
func FindMailbox(ctx context.Context, key []byte, opts Options) (netip.AddrPort, error) {
	if len(key) != KeySize {
		return netip.AddrPort{}, fmt.Errorf("lan: a mailbox key has %d bytes, not %d", len(key), KeySize)
	}
	l, err := listen(ctx, opts)
	if err != nil {
		return netip.AddrPort{}, err
	}
	defer l.close()
	defer ask(ctx, opts)()
	for {
		p, addr, err := l.next(ctx)
		if err != nil {
			return netip.AddrPort{}, err
		}
		if p.Tags != nil && p.hasKey(key) {
			return addr, nil
		}
	}
}

// askAt is when a finder sends its queries, after it starts listening: at
// once, and again in case the first was lost.
var askAt = []time.Duration{0, 500 * time.Millisecond, 2 * time.Second}

// ask sends queries in the background, so announcers repeat themselves at
// once instead of at their next scheduled round. The returned function
// stops it. Failures are ignored: scheduled rounds still arrive.
func ask(ctx context.Context, opts Options) (stop func()) {
	qport, err := opts.queryPort()
	if err != nil {
		return func() {}
	}
	s, err := newSender(opts.Loopback, qport)
	if err != nil {
		return func() {}
	}
	actx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer s.conn.Close()
		start := time.Now()
		for _, at := range askAt {
			t := time.NewTimer(time.Until(start.Add(at)))
			select {
			case <-actx.Done():
				t.Stop()
				return
			case <-t.C:
			}
			_, _ = s.send(encodeQuery)
		}
	}()
	return func() { cancel(); <-done }
}

// listener receives announcements.
type listener struct {
	conn     *net.UDPConn
	buf      []byte
	stopRead func() bool // stops closing conn on ctx cancel
	stop     context.CancelFunc
	wg       sync.WaitGroup
}

// listen opens the discovery port. Outside loopback mode it joins the
// multicast group on every suitable interface, and receives broadcasts too
// since it binds the wildcard address. net.ListenMulticastUDP sets the
// address-reuse options each platform needs, so several finders on one
// machine can listen at once.
func listen(ctx context.Context, opts Options) (*listener, error) {
	return listenOn(ctx, opts, false)
}

// listenShared is listen for a socket that must leave the port to others:
// outside loopback mode it fails rather than bind the port exclusively.
func listenShared(ctx context.Context, opts Options) (*listener, error) {
	return listenOn(ctx, opts, true)
}

func listenOn(ctx context.Context, opts Options, shared bool) (*listener, error) {
	port, err := opts.port()
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	l := &listener{buf: make([]byte, 64<<10)} // larger than any datagram, so none is truncated
	var joined map[int]bool
	if opts.Loopback {
		l.conn, err = net.ListenUDP("udp4", &net.UDPAddr{IP: localhost.AsSlice(), Port: port})
	} else {
		gaddr := &net.UDPAddr{IP: group.AsSlice(), Port: port}
		ifs, _ := interfaces()
		joined = make(map[int]bool)
		for _, ifi := range ifs {
			if l.conn, err = net.ListenMulticastUDP("udp4", &ifi.Interface, gaddr); err == nil {
				joined[ifi.Index] = true
				break
			}
		}
		if l.conn == nil {
			// No interface could join yet: listen anyway, for broadcasts and
			// for interfaces that come up later.
			l.conn, err = net.ListenMulticastUDP("udp4", nil, gaddr)
			if err != nil && !shared {
				l.conn, err = net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4zero, Port: port})
			}
		}
	}
	if err != nil {
		return nil, fmt.Errorf("lan: listen on UDP port %d: %w", port, err)
	}

	// Closing the socket is what interrupts a blocked read on cancel.
	l.stopRead = context.AfterFunc(ctx, func() { l.conn.Close() })
	jctx, stop := context.WithCancel(ctx)
	l.stop = stop
	if joined != nil {
		pc := ipv4.NewPacketConn(l.conn)
		join(pc, joined)
		l.wg.Go(func() {
			t := time.NewTicker(rejoinInterval)
			defer t.Stop()
			for {
				select {
				case <-jctx.Done():
					return
				case <-t.C:
					join(pc, joined)
				}
			}
		})
	}
	return l, nil
}

// join joins the group on suitable interfaces not yet joined. joined maps
// interface index to membership; interfaces that went away are forgotten so
// they are joined again if they come back.
func join(pc *ipv4.PacketConn, joined map[int]bool) {
	ifs, err := interfaces()
	if err != nil {
		return
	}
	present := make(map[int]bool, len(ifs))
	gaddr := &net.UDPAddr{IP: group.AsSlice()}
	for _, ifi := range ifs {
		present[ifi.Index] = true
		if !joined[ifi.Index] && pc.JoinGroup(&ifi.Interface, gaddr) == nil {
			joined[ifi.Index] = true
		}
	}
	for i := range joined {
		if !present[i] {
			delete(joined, i)
		}
	}
}

func (l *listener) close() {
	l.stopRead()
	l.stop()
	l.wg.Wait()
	l.conn.Close()
}

// next returns the next valid announcement and the address it points to. It
// fails when ctx is done, the read deadline passes, or the socket keeps
// failing.
func (l *listener) next(ctx context.Context) (packet, netip.AddrPort, error) {
	failures := 0
	for {
		n, src, err := l.conn.ReadFromUDPAddrPort(l.buf)
		if err != nil {
			if ctx.Err() != nil {
				return packet{}, netip.AddrPort{}, ctx.Err()
			}
			if errors.Is(err, os.ErrDeadlineExceeded) || errors.Is(err, net.ErrClosed) {
				return packet{}, netip.AddrPort{}, err
			}
			// Some errors concern a single datagram (Windows reports ICMP
			// errors this way): skip them, but do not spin on a socket that
			// keeps failing.
			if failures++; failures >= 100 {
				return packet{}, netip.AddrPort{}, fmt.Errorf("lan: receive: %w", err)
			}
			continue
		}
		failures = 0
		ip := src.Addr().Unmap()
		p, ok := parse(l.buf[:n])
		if !ok || !ip.Is4() || ip.IsUnspecified() || ip.IsMulticast() {
			continue
		}
		return p, netip.AddrPortFrom(ip, uint16(p.Port)), nil
	}
}
