// Package netconfig builds peer connections from Beam's network settings.
package netconfig

import (
	"time"

	"github.com/pion/ice/v4"
	"github.com/pion/webrtc/v4"
)

// DefaultSTUN is used when no STUN server is configured.
const DefaultSTUN = "stun:stun.l.google.com:19302"

// Config describes how peers find each other.
type Config struct {
	// STUN lists STUN server URLs. Empty means DefaultSTUN unless NoSTUN is set.
	STUN []string
	// NoSTUN disables STUN, leaving only local (host) candidates. Useful on a
	// LAN or when no outside traffic is wanted.
	NoSTUN bool
}

// ICEServers returns the ICE server list for c.
func (c Config) ICEServers() []webrtc.ICEServer {
	if c.NoSTUN {
		return nil
	}
	urls := c.STUN
	if len(urls) == 0 {
		urls = []string{DefaultSTUN}
	}
	return []webrtc.ICEServer{{URLs: urls}}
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

func newSettings() webrtc.SettingEngine {
	settings := webrtc.SettingEngine{}
	settings.SetICETimeouts(iceDisconnectedTimeout, 0, iceKeepaliveInterval)
	settings.SetSCTPMaxReceiveBufferSize(sctpReceiveBuffer)
	// DTLS already authenticates every packet, so SCTP's CRC32c adds nothing
	// (RFC 9653). Both peers must agree; pion negotiates it.
	settings.EnableSCTPZeroChecksum(true)
	return settings
}

// PeerFactory returns a constructor for peer connections configured by c.
func (c Config) PeerFactory() func() (*webrtc.PeerConnection, error) {
	settings := newSettings()
	api := webrtc.NewAPI(webrtc.WithSettingEngine(settings))
	cfg := webrtc.Configuration{ICEServers: c.ICEServers()}
	return func() (*webrtc.PeerConnection, error) {
		return api.NewPeerConnection(cfg)
	}
}

// Loopback returns a constructor for peer connections that gather only UDP4
// loopback candidates and never contact a server. It is meant for tests.
func Loopback() func() (*webrtc.PeerConnection, error) {
	settings := newSettings()
	settings.SetICEMulticastDNSMode(ice.MulticastDNSModeDisabled)
	settings.SetIncludeLoopbackCandidate(true)
	settings.SetNetworkTypes([]webrtc.NetworkType{webrtc.NetworkTypeUDP4})
	api := webrtc.NewAPI(webrtc.WithSettingEngine(settings))
	return func() (*webrtc.PeerConnection, error) {
		return api.NewPeerConnection(webrtc.Configuration{})
	}
}
