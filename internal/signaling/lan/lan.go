// Package lan finds a Beam pairing server on the local network without any
// configured server.
//
// The sending side runs a pairing server in-process and announces where it
// listens with small UDP packets; the other side listens for an announcement
// that matches what it is looking for and dials the announcing host. There
// are two kinds of announcement:
//
//   - Code: the nameplate (the number) of a pairing code such as
//     42-harbor-lantern. The words are the secret and are never sent.
//   - Mailboxes: a saved device waiting on mailboxes it shares with paired
//     devices. Each mailbox is identified by a 32-byte secret key, and each
//     packet carries a fresh random nonce and, per key, a tag derived from
//     key and nonce, so observers cannot link announcements to each other
//     or to a device.
//
// Announcements are sent to UDP port [DefaultPort] of the administratively
// scoped IPv4 multicast group 239.255.66.77, with TTL 1, on every suitable
// interface, and also to each interface's directed broadcast address because
// some Wi-Fi networks drop multicast. Only IPv4 is supported for now.
//
// Discovery only says where to connect: an attacker on the network can
// announce anything, so the pairing protocol on top (CPace with the code, or
// the mailbox keys) is what authenticates the peer. Finders treat every
// packet as hostile and ignore anything malformed.
package lan

import (
	"errors"
	"fmt"
	"net/netip"
	"time"
)

// DefaultPort is the UDP port announcements are sent to and finders listen
// on, picked to stay clear of ports in common use.
const DefaultPort = 47318

// group is the multicast group announcements are sent to. It lies in
// 239.255.0.0/16, the IPv4 Local Scope (RFC 2365): administratively scoped
// addresses that routers at the edge of a site do not forward, so together
// with TTL 1 announcements stay on the local link. It avoids the well-known
// groups in that range (such as SSDP's 239.255.255.250).
var group = netip.AddrFrom4([4]byte{239, 255, 66, 77})

// MaxKeys bounds the mailbox keys in one announcement (and so its size).
const MaxKeys = 32

// KeySize is the length of a mailbox key.
const KeySize = 32

// maxNameplate matches the nameplate range of pairing codes.
const maxNameplate = 99999

// ambiguityWindow is how long FindCode keeps listening after its first match
// for a different host announcing the same nameplate. It is a little longer
// than the announcer's early interval, so a competing announcer that is
// still in its first two seconds is always heard.
const ambiguityWindow = 300 * time.Millisecond

// ErrAmbiguous means two different announcers offered the same nameplate,
// so the code cannot tell them apart.
var ErrAmbiguous = errors.New("more than one computer on this network is offering that code number; ask the sender to run beam send again for a new code")

// Announcement says where an in-process pairing server listens.
type Announcement struct {
	// Port is the TCP port of the pairing server, 1..65535.
	Port int
	// Nameplate is the code nameplate, or 0.
	Nameplate int
	// Keys are mailbox keys (KeySize bytes each), at most MaxKeys. They are
	// mutually exclusive with Nameplate.
	Keys [][]byte
}

// Validate reports whether a can be announced: a valid port and exactly one
// of a nameplate or 1..MaxKeys keys of KeySize bytes.
func (a Announcement) Validate() error {
	if a.Port < 1 || a.Port > 65535 {
		return fmt.Errorf("lan: invalid port %d", a.Port)
	}
	if a.Nameplate < 0 || a.Nameplate > maxNameplate {
		return fmt.Errorf("lan: nameplate %d is out of range", a.Nameplate)
	}
	switch {
	case a.Nameplate != 0 && len(a.Keys) > 0:
		return errors.New("lan: an announcement has a nameplate or keys, not both")
	case a.Nameplate == 0 && len(a.Keys) == 0:
		return errors.New("lan: an announcement needs a nameplate or keys")
	case len(a.Keys) > MaxKeys:
		return fmt.Errorf("lan: %d keys is more than %d", len(a.Keys), MaxKeys)
	}
	for _, k := range a.Keys {
		if len(k) != KeySize {
			return fmt.Errorf("lan: a mailbox key has %d bytes, not %d", len(k), KeySize)
		}
	}
	return nil
}

// Options configure discovery. The zero value announces and listens on the
// local network at DefaultPort.
type Options struct {
	// Port is the UDP discovery port; 0 means DefaultPort.
	Port int
	// Interval between announcements; 0 means the default: announce at
	// once, then every 250ms for the first 2s, then every 1s.
	Interval time.Duration
	// Loopback restricts everything to 127.0.0.1 unicast (tests, and
	// machines where multicast is unavailable): announcements go to
	// 127.0.0.1:Port and finders listen on 127.0.0.1:Port. Only one finder
	// per port can listen in this mode.
	Loopback bool
	// QueryPort is where finders send queries and announcers answer them.
	// 0 means Port, except in loopback mode, where only one socket may own
	// a port: there 0 turns queries off, and a test gives a free port.
	QueryPort int
}

// queryPort is where queries go (see QueryPort); it fails if queries are
// off.
func (o Options) queryPort() (int, error) {
	switch {
	case o.QueryPort < 0 || o.QueryPort > 65535:
		return 0, fmt.Errorf("lan: invalid query port %d", o.QueryPort)
	case o.Loopback && o.QueryPort != 0 && o.QueryPort == o.Port:
		return 0, errors.New("lan: in loopback mode the query port must differ from the discovery port")
	case o.QueryPort != 0:
		return o.QueryPort, nil
	case o.Loopback:
		return 0, errors.New("lan: queries are off in loopback mode without a query port")
	}
	return o.port()
}

func (o Options) port() (int, error) {
	switch {
	case o.QueryPort < 0 || o.QueryPort > 65535:
		return 0, fmt.Errorf("lan: invalid query port %d", o.QueryPort)
	case o.Port == 0:
		return DefaultPort, nil
	case o.Port < 0 || o.Port > 65535:
		return 0, fmt.Errorf("lan: invalid discovery port %d", o.Port)
	}
	return o.Port, nil
}

// delay is the wait before the next announcement, elapsed after the first.
func (o Options) delay(elapsed time.Duration) time.Duration {
	switch {
	case o.Interval > 0:
		return o.Interval
	case elapsed < 2*time.Second:
		return 250 * time.Millisecond
	}
	return time.Second
}
