// Package netconfig builds peer connections from Beam's network settings:
// STUN servers to discover public addresses, TURN relays for networks where a
// direct connection is impossible, and the ICE and SCTP tuning both peers use.
package netconfig

import (
	"errors"
	"fmt"
	"net"
	"time"

	"github.com/pion/ice/v4"
	"github.com/pion/stun/v4"
	"github.com/pion/webrtc/v4"
)

// DefaultSTUN is used when no STUN server is configured.
const DefaultSTUN = "stun:stun.l.google.com:19302"

// Config describes how peers find each other.
type Config struct {
	// STUN lists STUN server URLs. Empty means DefaultSTUN unless NoSTUN is set.
	STUN []string
	// NoSTUN disables STUN, leaving only local (host) candidates and any
	// TURN relays. Useful on a LAN or when no outside traffic is wanted.
	NoSTUN bool
	// TURN lists relays for networks where a direct path cannot be found.
	// Only one peer needs one for the relay to work.
	TURN []TURNServer
	// RelayOnly sends all traffic through a TURN relay, never directly.
	// It requires at least one TURN server.
	RelayOnly bool

	// loopback restricts gathering to UDP4 loopback (tests only).
	loopback bool
}

// TURNServer is one relay and its long-term credentials.
type TURNServer struct {
	URL      string `json:"url"`
	Username string `json:"username"`
	Password string `json:"password"`
}

// Validate checks every URL and the relay settings.
func (c Config) Validate() error {
	for _, u := range c.STUN {
		uri, err := stun.ParseURI(u)
		if err != nil {
			return fmt.Errorf("invalid STUN server %q: %w", u, err)
		}
		if uri.Scheme != stun.SchemeTypeSTUN && uri.Scheme != stun.SchemeTypeSTUNS {
			return fmt.Errorf("invalid STUN server %q: it must start with stun: or stuns:", u)
		}
	}
	for _, t := range c.TURN {
		uri, err := stun.ParseURI(t.URL)
		if err != nil {
			return fmt.Errorf("invalid TURN server %q: %w", t.URL, err)
		}
		if uri.Scheme != stun.SchemeTypeTURN && uri.Scheme != stun.SchemeTypeTURNS {
			return fmt.Errorf("invalid TURN server %q: it must start with turn: or turns:", t.URL)
		}
		if t.Username == "" || t.Password == "" {
			return fmt.Errorf("TURN server %s needs a username and a password", t.URL)
		}
	}
	if c.RelayOnly && len(c.TURN) == 0 {
		return errors.New("relay-only mode needs a TURN server")
	}
	return nil
}

// ICEServers returns the ICE server list for c.
func (c Config) ICEServers() []webrtc.ICEServer {
	var servers []webrtc.ICEServer
	if !c.NoSTUN {
		urls := c.STUN
		if len(urls) == 0 {
			urls = []string{DefaultSTUN}
		}
		servers = append(servers, webrtc.ICEServer{URLs: urls})
	}
	for _, t := range c.TURN {
		servers = append(servers, webrtc.ICEServer{URLs: []string{t.URL}, Username: t.Username, Credential: t.Password})
	}
	return servers
}

// ICE timing. pion's ICE failure timeout also limits how long a peer waits
// for the other side to start connecting, which with manual signaling can take
// minutes, so it is disabled; the transfer session fails an established
// connection that stays disconnected instead.
const (
	iceDisconnectedTimeout = 5 * time.Second
	iceKeepaliveInterval   = 2 * time.Second
)

// sctpReceiveBuffer is the SCTP receive window. Throughput on a connection is
// at most window/RTT, so pion's 1 MiB default caps a 40 ms path near 25 MB/s.
const sctpReceiveBuffer = 8 << 20

func (c Config) settings() webrtc.SettingEngine {
	settings := webrtc.SettingEngine{}
	settings.SetICETimeouts(iceDisconnectedTimeout, 0, iceKeepaliveInterval)
	settings.SetSCTPMaxReceiveBufferSize(sctpReceiveBuffer)
	// DTLS already authenticates every packet, so SCTP's CRC32c adds nothing
	// (RFC 9653). Both peers must agree; pion negotiates it.
	settings.EnableSCTPZeroChecksum(true)
	if c.loopback {
		settings.SetICEMulticastDNSMode(ice.MulticastDNSModeDisabled)
		settings.SetIncludeLoopbackCandidate(true)
		settings.SetNetworkTypes([]webrtc.NetworkType{webrtc.NetworkTypeUDP4})
		// Only loopback, so tests never depend on (or use) the machine's
		// real networks.
		settings.SetIPFilter(func(ip net.IP) bool { return ip.IsLoopback() })
	}
	return settings
}

// PeerFactory returns a constructor for peer connections configured by c.
// Call Validate first; invalid settings surface when a connection is made.
func (c Config) PeerFactory() func() (*webrtc.PeerConnection, error) {
	api := webrtc.NewAPI(webrtc.WithSettingEngine(c.settings()))
	cfg := webrtc.Configuration{ICEServers: c.ICEServers()}
	if c.RelayOnly {
		cfg.ICETransportPolicy = webrtc.ICETransportPolicyRelay
	}
	return func() (*webrtc.PeerConnection, error) {
		return api.NewPeerConnection(cfg)
	}
}

// Loopback returns a constructor for peer connections that gather only UDP4
// loopback candidates and never contact a server. It is meant for tests.
func Loopback() func() (*webrtc.PeerConnection, error) {
	return Config{NoSTUN: true, loopback: true}.PeerFactory()
}

// LoopbackWith is Loopback with c's TURN and relay settings, for tests that
// run a local TURN server.
func LoopbackWith(c Config) func() (*webrtc.PeerConnection, error) {
	c.loopback = true
	return c.PeerFactory()
}
