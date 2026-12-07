package rendezvous

import (
	"bytes"
	"context"
	"crypto/cipher"
	"crypto/hkdf"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"strings"
	"sync"

	"filippo.io/cpace"
	"github.com/coder/websocket"
	"github.com/pion/webrtc/v4"
	"golang.org/x/crypto/chacha20poly1305"
)

// Errors a person can act on.
var (
	// ErrWrongCode means the receiver's code did not match (or no longer
	// exists).
	ErrWrongCode = errors.New("that code did not work: it is wrong, expired, or was already used")
	// ErrCodeBurned means someone tried a wrong code, so the sender's code
	// can no longer be used.
	ErrCodeBurned = errors.New("someone entered a wrong code, so this code no longer works; run beam send again for a new one")
	// ErrNotPaired means the other device of a saved pair did not prove it
	// holds the same secret: it may have removed this device, or someone
	// else reached the mailbox.
	ErrNotPaired = errors.New("the other device did not recognize this one; it may have removed the pairing (pair again with beam pair)")
	// ErrNotWaiting means a local-network server had nobody waiting at the
	// mailbox.
	ErrNotWaiting = errors.New("the other device is not waiting")
	// ErrBusy means another client with the same role is already waiting at
	// the mailbox, or the other device is busy with another transfer.
	ErrBusy = errors.New("the other device is busy with another transfer")
	// ErrWaitExpired means the server stopped a wait at a mailbox after its
	// time limit; wait again to keep waiting.
	ErrWaitExpired = errors.New("the wait at the pairing server ran out")
	// ErrOldServer means the pairing server predates saved devices.
	ErrOldServer = errors.New("this pairing server is too old for saved devices; update beam server")
)

// confirmation is the first sealed message each side sends; decrypting it
// proves both sides derived the same key, and so typed the same code.
var confirmation = []byte("beam-rendezvous-confirm-v1")

// errAuth means a message arrived but did not authenticate: with keys from
// different codes, or altered on the way.
var errAuth = errors.New("a message from the other side failed authentication; the pairing server may be tampering")

// mismatch is sent, unsealed, by a sender that saw a wrong code, so the
// receiver fails authentication at once instead of waiting.
var mismatch = []byte("beam-rendezvous-mismatch")

// ServerURL turns an address such as "beam.example.com", "https://..." or
// "ws://host:port" into the WebSocket URL to dial. An address without a
// scheme uses wss:// on port 443 (or none) and plain ws:// on any other port,
// which is how `beam server` runs by default; give wss:// explicitly for a
// TLS server on another port.
func ServerURL(addr string) (string, error) {
	if !strings.Contains(addr, "://") {
		scheme := "wss://"
		hostport, _, _ := strings.Cut(addr, "/")
		if _, port, err := net.SplitHostPort(hostport); err == nil && port != "443" {
			scheme = "ws://"
		}
		addr = scheme + addr
	}
	u, err := url.Parse(addr)
	if err != nil || u.Host == "" {
		return "", fmt.Errorf("invalid pairing server address %q", addr)
	}
	switch u.Scheme {
	case "ws", "wss":
	case "http":
		u.Scheme = "ws"
	case "https":
		u.Scheme = "wss"
	default:
		return "", fmt.Errorf("invalid pairing server address %q: use ws://, wss://, http:// or https://", addr)
	}
	return u.String(), nil
}

// Host is a code opened by the sender, waiting for its receiver.
type Host struct {
	ws        *websocket.Conn
	nameplate int
	code      string

	mu      sync.Mutex
	channel *Channel
	err     error
}

// Open connects to the server at addr and opens a new code.
func Open(ctx context.Context, addr string) (*Host, error) {
	ws, err := dial(ctx, addr)
	if err != nil {
		return nil, err
	}
	if err := send(ctx, ws, frame{Op: opOpen, Version: Version}); err != nil {
		ws.CloseNow()
		return nil, err
	}
	f, err := recv(ctx, ws)
	if err != nil {
		ws.CloseNow()
		return nil, err
	}
	if f.Op != opOpened || f.Nameplate <= 0 || f.Nameplate > maxNameplate {
		ws.CloseNow()
		return nil, fmt.Errorf("unexpected reply from the pairing server")
	}
	code, err := newCode(f.Nameplate)
	if err != nil {
		ws.CloseNow()
		return nil, err
	}
	return &Host{ws: ws, nameplate: f.Nameplate, code: code}, nil
}

// Code is what the receiver types.
func (h *Host) Code() string { return h.code }

// Nameplate is the number at the start of the code: the only part of it
// the server, or the local network, ever sees.
func (h *Host) Nameplate() int { return h.nameplate }

// pair waits for the receiver, then runs the key exchange. It runs once;
// later calls return the same result.
func (h *Host) pair(ctx context.Context) (*Channel, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.channel != nil || h.err != nil {
		return h.channel, h.err
	}
	h.channel, h.err = h.handshake(ctx)
	if h.err != nil {
		// Leave at once, so a receiver with the wrong code is told now
		// rather than when its own timeout runs out.
		h.ws.CloseNow()
	}
	return h.channel, h.err
}

func (h *Host) handshake(ctx context.Context) (*Channel, error) {
	if err := awaitPaired(ctx, h.ws); err != nil {
		return nil, err
	}
	return hostKeys(ctx, h.ws, h.code, contextInfo(h.nameplate), ErrCodeBurned)
}

// Wait waits for the receiver to join and complete the key exchange.
func (h *Host) Wait(ctx context.Context) (*Channel, error) { return h.pair(ctx) }

// awaitPaired reads the server's word that the other side has arrived.
func awaitPaired(ctx context.Context, ws *websocket.Conn) error {
	f, err := recv(ctx, ws)
	if err != nil {
		return err
	}
	if f.Op != opPaired {
		return fmt.Errorf("unexpected reply from the pairing server")
	}
	return nil
}

// hostKeys runs the key exchange as the side that waited, with password
// (the code, or a saved pair's secret), and checks the other side's
// confirmation. A mismatch fails with wrong, after telling the other side.
func hostKeys(ctx context.Context, ws *websocket.Conn, password string, ci *cpace.ContextInfo, wrong error) (*Channel, error) {
	msgA, state, err := cpace.Start(password, ci)
	if err != nil {
		return nil, err
	}
	if err := send(ctx, ws, frame{Op: opMsg, Body: msgA}); err != nil {
		return nil, err
	}
	msgB, err := recvMsg(ctx, ws)
	if err != nil {
		return nil, err
	}
	key, err := state.Finish(msgB)
	if err != nil {
		return nil, wrong // a malformed reply; the code is spent
	}
	ch, err := newChannel(ws, key, true)
	if err != nil {
		return nil, err
	}
	// The joining side confirms first; a wrong code fails here.
	got, err := ch.open(ctx)
	if errors.Is(err, errAuth) || (err == nil && !bytes.Equal(got, confirmation)) {
		_ = send(ctx, ws, frame{Op: opMsg, Body: mismatch})
		return nil, wrong
	}
	if err != nil {
		return nil, err
	}
	if err := ch.seal(ctx, confirmation); err != nil {
		return nil, err
	}
	return ch, nil
}

// guestKeys runs the key exchange as the side that joined.
func guestKeys(ctx context.Context, ws *websocket.Conn, password string, ci *cpace.ContextInfo, wrong error) (*Channel, error) {
	msgA, err := recvMsg(ctx, ws)
	if err != nil {
		return nil, err
	}
	msgB, key, err := cpace.Exchange(password, ci, msgA)
	if err != nil {
		return nil, fmt.Errorf("pairing failed: %w", err)
	}
	if err := send(ctx, ws, frame{Op: opMsg, Body: msgB}); err != nil {
		return nil, err
	}
	ch, err := newChannel(ws, key, false)
	if err != nil {
		return nil, err
	}
	if err := ch.seal(ctx, confirmation); err != nil {
		return nil, err
	}
	// A host with a different password answers with a message that does
	// not authenticate.
	got, err := ch.open(ctx)
	if errors.Is(err, errAuth) || (err == nil && !bytes.Equal(got, confirmation)) {
		return nil, wrong
	}
	if err != nil {
		return nil, err
	}
	return ch, nil
}

// Send waits for the receiver to join, then sends desc.
func (h *Host) Send(ctx context.Context, desc webrtc.SessionDescription) error {
	ch, err := h.pair(ctx)
	if err != nil {
		return err
	}
	return ch.Send(ctx, desc)
}

// Receive waits for the receiver to join, then returns its description.
func (h *Host) Receive(ctx context.Context) (webrtc.SessionDescription, error) {
	ch, err := h.pair(ctx)
	if err != nil {
		return webrtc.SessionDescription{}, err
	}
	return ch.Receive(ctx)
}

// SendCandidates waits for the receiver to join, then sends candidates.
func (h *Host) SendCandidates(ctx context.Context, candidates []string, last bool) error {
	ch, err := h.pair(ctx)
	if err != nil {
		return err
	}
	return ch.SendCandidates(ctx, candidates, last)
}

// ReceiveCandidates waits for the receiver to join, then returns its next
// candidates.
func (h *Host) ReceiveCandidates(ctx context.Context) ([]string, bool, error) {
	ch, err := h.pair(ctx)
	if err != nil {
		return nil, false, err
	}
	return ch.ReceiveCandidates(ctx)
}

// Close ends the session with the server.
func (h *Host) Close() error { return h.ws.Close(websocket.StatusNormalClosure, "") }

// Join connects to the server at addr with a code typed by the receiver and
// completes the key exchange.
func Join(ctx context.Context, addr, typed string) (*Channel, error) {
	code, nameplate, err := ParseCode(typed)
	if err != nil {
		return nil, err
	}
	ws, err := dial(ctx, addr)
	if err != nil {
		return nil, err
	}
	ch, err := join(ctx, ws, code, nameplate)
	if err != nil {
		ws.CloseNow()
		return nil, err
	}
	return ch, nil
}

func join(ctx context.Context, ws *websocket.Conn, code string, nameplate int) (*Channel, error) {
	if err := send(ctx, ws, frame{Op: opJoin, Version: Version, Nameplate: nameplate}); err != nil {
		return nil, err
	}
	err := awaitPaired(ctx, ws)
	var serverErr *serverError
	if errors.As(err, &serverErr) && serverErr.code == errUnknownCode {
		return nil, ErrWrongCode
	}
	if err != nil {
		return nil, err
	}
	return guestKeys(ctx, ws, code, contextInfo(nameplate), ErrWrongCode)
}

// Meet meets the other device of a saved pair at mailbox on the server at
// addr, and runs the key exchange with their shared secret. sending is this
// side's role: the server pairs a sender only with a receiver. Whoever
// arrives first waits for the other, until ctx ends; waiting, if not nil, is
// called once when this side starts to wait.
func Meet(ctx context.Context, addr, mailbox string, secret []byte, sending bool, waiting func()) (*Channel, error) {
	if !validMailbox(mailbox) || len(secret) == 0 {
		return nil, errors.New("rendezvous: invalid mailbox or secret")
	}
	ws, err := dial(ctx, addr)
	if err != nil {
		return nil, err
	}
	ch, err := meet(ctx, ws, mailbox, secret, sending, waiting)
	if err != nil {
		ws.CloseNow()
		return nil, err
	}
	return ch, nil
}

func meet(ctx context.Context, ws *websocket.Conn, mailbox string, secret []byte, sending bool, waiting func()) (*Channel, error) {
	role := roleReceive
	if sending {
		role = roleSend
	}
	if err := send(ctx, ws, frame{Op: opMeet, Version: Version, Mailbox: mailbox, Role: role}); err != nil {
		return nil, err
	}
	f, err := recv(ctx, ws)
	var serverErr *serverError
	if errors.As(err, &serverErr) {
		switch serverErr.code {
		case errUnknownCode:
			return nil, ErrNotWaiting
		case errBusy:
			return nil, ErrBusy
		case errRequest:
			return nil, ErrOldServer
		}
	}
	if err != nil {
		return nil, err
	}
	ci := cpace.NewContextInfo("beam-device-host", "beam-device-guest", fmt.Appendf(nil, "beam-rendezvous-v%d mailbox=%s", Version, mailbox))
	switch f.Op {
	case opPaired:
		return guestKeys(ctx, ws, string(secret), ci, ErrNotPaired)
	case opOpened:
		if f.Mailbox != mailbox {
			return nil, fmt.Errorf("unexpected reply from the pairing server")
		}
		if waiting != nil {
			waiting()
		}
		if err := awaitPaired(ctx, ws); err != nil {
			if errors.As(err, &serverErr) && serverErr.code == errExpired {
				return nil, ErrWaitExpired
			}
			return nil, err
		}
		return hostKeys(ctx, ws, string(secret), ci, ErrNotPaired)
	}
	return nil, fmt.Errorf("unexpected reply from the pairing server")
}

// contextInfo binds the key exchange to Beam, the protocol version, and the
// nameplate.
func contextInfo(nameplate int) *cpace.ContextInfo {
	return cpace.NewContextInfo("beam-sender", "beam-receiver", fmt.Appendf(nil, "beam-rendezvous-v%d nameplate=%d", Version, nameplate))
}

// Channel is an encrypted, authenticated message channel through the server.
type Channel struct {
	ws        *websocket.Conn
	secret    []byte // for saving the other device; see PairingSecret
	sendAEAD  cipher.AEAD
	recvAEAD  cipher.AEAD
	sendN     uint64
	recvN     uint64
	sendMu    sync.Mutex
	recvMu    sync.Mutex
	closeOnce sync.Once
}

func newChannel(ws *websocket.Conn, key []byte, host bool) (*Channel, error) {
	toGuest, err := hkdf.Key(sha256.New, key, nil, "beam rendezvous sender to receiver", chacha20poly1305.KeySize)
	if err != nil {
		return nil, err
	}
	toHost, err := hkdf.Key(sha256.New, key, nil, "beam rendezvous receiver to sender", chacha20poly1305.KeySize)
	if err != nil {
		return nil, err
	}
	if !host {
		toGuest, toHost = toHost, toGuest
	}
	sendAEAD, err := chacha20poly1305.New(toGuest)
	if err != nil {
		return nil, err
	}
	recvAEAD, err := chacha20poly1305.New(toHost)
	if err != nil {
		return nil, err
	}
	secret, err := hkdf.Key(sha256.New, key, nil, "beam device pairing secret v1", 32)
	if err != nil {
		return nil, err
	}
	return &Channel{ws: ws, secret: secret, sendAEAD: sendAEAD, recvAEAD: recvAEAD}, nil
}

func (c *Channel) seal(ctx context.Context, plaintext []byte) error {
	c.sendMu.Lock()
	defer c.sendMu.Unlock()
	body := c.sendAEAD.Seal(nil, nonce(c.sendN), plaintext, nil)
	if len(body) > MaxBody {
		return fmt.Errorf("message too large for the pairing server")
	}
	c.sendN++
	return send(ctx, c.ws, frame{Op: opMsg, Body: body})
}

func (c *Channel) open(ctx context.Context) ([]byte, error) {
	c.recvMu.Lock()
	defer c.recvMu.Unlock()
	body, err := recvMsg(ctx, c.ws)
	if err != nil {
		return nil, err
	}
	plaintext, err := c.recvAEAD.Open(nil, nonce(c.recvN), body, nil)
	if err != nil {
		return nil, errAuth
	}
	c.recvN++
	return plaintext, nil
}

// ErrIncompatible means the other side runs a version of Beam whose
// signaling does not match this one's.
var ErrIncompatible = errors.New("the other side runs an incompatible version of Beam; update both sides")

// descFormat marks descriptions sent without candidates, which follow in
// candidate messages. Descriptions from older clients have no format; they
// never read trickled candidates, so pairing with one fails at once rather
// than as a connection timeout. The server relays both alike.
const descFormat = 2

// description is the message that carries a session description.
type description struct {
	Type   webrtc.SDPType `json:"type"`
	SDP    string         `json:"sdp"`
	Format int            `json:"format"`
}

// Send seals desc and sends it to the peer.
func (c *Channel) Send(ctx context.Context, desc webrtc.SessionDescription) error {
	data, err := json.Marshal(description{Type: desc.Type, SDP: desc.SDP, Format: descFormat})
	if err != nil {
		return err
	}
	return c.seal(ctx, data)
}

// Receive returns the peer's next description.
func (c *Channel) Receive(ctx context.Context) (webrtc.SessionDescription, error) {
	data, err := c.open(ctx)
	if err != nil {
		return webrtc.SessionDescription{}, err
	}
	var d description
	if err := json.Unmarshal(data, &d); err != nil {
		return webrtc.SessionDescription{}, fmt.Errorf("invalid session description from the other side: %w", err)
	}
	if d.SDP == "" {
		return webrtc.SessionDescription{}, errors.New("expected a session description from the other side")
	}
	if d.Format != descFormat {
		return webrtc.SessionDescription{}, ErrIncompatible
	}
	return webrtc.SessionDescription{Type: d.Type, SDP: d.SDP}, nil
}

// candidates is the message that carries trickled ICE candidates, sent
// after the description. A description message has "type" and "sdp"
// instead.
type candidates struct {
	Candidates []string `json:"candidates"`
	Last       bool     `json:"last,omitempty"`
}

// SendCandidates seals candidates found after the description and sends
// them to the peer; last marks the final message.
func (c *Channel) SendCandidates(ctx context.Context, cands []string, last bool) error {
	if cands == nil {
		cands = []string{}
	}
	data, err := json.Marshal(candidates{Candidates: cands, Last: last})
	if err != nil {
		return err
	}
	return c.seal(ctx, data)
}

// ReceiveCandidates returns the peer's next candidates and whether they are
// its last.
func (c *Channel) ReceiveCandidates(ctx context.Context) ([]string, bool, error) {
	data, err := c.open(ctx)
	if err != nil {
		return nil, false, err
	}
	var m candidates
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&m); err != nil || m.Candidates == nil {
		return nil, false, errors.New("expected ICE candidates from the other side")
	}
	return m.Candidates, m.Last, nil
}

// PairingSecret is a 32-byte secret that only the two sides of this channel
// share. Saving it lets the devices meet again later without a code.
func (c *Channel) PairingSecret() []byte { return bytes.Clone(c.secret) }

// MaxDeviceName bounds the device name sent by ExchangeNames.
const MaxDeviceName = 64

// hello is the message that carries a device's proposed name when pairing.
type hello struct {
	Device string `json:"device"`
}

// ExchangeNames sends this device's proposed name and returns the other
// side's. The name it returns is untrusted: printable ASCII of at most
// MaxDeviceName bytes, but otherwise as the other side chose it.
func (c *Channel) ExchangeNames(ctx context.Context, name string) (string, error) {
	data, err := json.Marshal(hello{Device: name})
	if err != nil {
		return "", err
	}
	if err := c.seal(ctx, data); err != nil {
		return "", err
	}
	data, err = c.open(ctx)
	if err != nil {
		return "", err
	}
	var h hello
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&h); err != nil || h.Device == "" || len(h.Device) > MaxDeviceName {
		return "", errors.New("expected a device name from the other side")
	}
	for i := 0; i < len(h.Device); i++ {
		if h.Device[i] < 0x20 || h.Device[i] > 0x7e {
			return "", errors.New("expected a device name from the other side")
		}
	}
	return h.Device, nil
}

// ready is the message a receiver sends once it has met a saved device: true
// if it takes the transfer, false if it is busy with another one.
type ready struct {
	Ready bool `json:"ready"`
}

// SendReady tells a device that has just met this one whether this one will
// take its transfer now.
func (c *Channel) SendReady(ctx context.Context, ok bool) error {
	data, err := json.Marshal(ready{Ready: ok})
	if err != nil {
		return err
	}
	return c.seal(ctx, data)
}

// AwaitReady waits for SendReady from the other side; ErrBusy means it
// is taking another transfer.
func (c *Channel) AwaitReady(ctx context.Context) error {
	data, err := c.open(ctx)
	if err != nil {
		return err
	}
	var r ready
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&r); err != nil {
		return errors.New("expected the other device to say whether it is ready")
	}
	if !r.Ready {
		return ErrBusy
	}
	return nil
}

// saved is the message that says whether a side saved the other when pairing.
type saved struct {
	Saved bool `json:"saved"`
}

// ExchangeSaved tells the other side whether this one saved it and returns
// whether the other side saved this one, so a pairing is kept only if both
// sides kept it.
func (c *Channel) ExchangeSaved(ctx context.Context, ok bool) (bool, error) {
	data, err := json.Marshal(saved{Saved: ok})
	if err != nil {
		return false, err
	}
	if err := c.seal(ctx, data); err != nil {
		return false, err
	}
	data, err = c.open(ctx)
	if err != nil {
		return false, err
	}
	var s saved
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&s); err != nil {
		return false, errors.New("expected the other side to say whether it saved this one")
	}
	return s.Saved, nil
}

// Close ends the session with the server.
func (c *Channel) Close() error {
	var err error
	c.closeOnce.Do(func() { err = c.ws.Close(websocket.StatusNormalClosure, "") })
	return err
}

// serverError is an error frame from the server.
type serverError struct{ code, reason string }

func (e *serverError) Error() string { return "pairing server: " + e.reason }

func dial(ctx context.Context, addr string) (*websocket.Conn, error) {
	u, err := ServerURL(addr)
	if err != nil {
		return nil, err
	}
	ws, _, err := websocket.Dial(ctx, u, nil)
	if err != nil {
		return nil, fmt.Errorf("connecting to the pairing server: %w", err)
	}
	ws.SetReadLimit(maxFrame)
	return ws, nil
}

func send(ctx context.Context, ws *websocket.Conn, f frame) error {
	data, err := json.Marshal(f)
	if err != nil {
		return err
	}
	if err := ws.Write(ctx, websocket.MessageText, data); err != nil {
		return fmt.Errorf("pairing server: %w", err)
	}
	return nil
}

// connLost is a broken connection to the pairing server. Its message is
// for people, with a short cause unless the connection simply closed; the
// WebSocket error stays reachable through errors.Is.
type connLost struct{ err error }

func (e connLost) Error() string {
	const msg = "lost the connection to the pairing server or the other side"
	var ce websocket.CloseError
	switch {
	case errors.As(e.err, &ce) && ce.Reason != "":
		return fmt.Sprintf("%s (closed: %s)", msg, ce.Reason)
	case errors.As(e.err, &ce):
		return fmt.Sprintf("%s (closed with status %d)", msg, int(ce.Code))
	case errors.Is(e.err, io.EOF), errors.Is(e.err, io.ErrUnexpectedEOF), errors.Is(e.err, net.ErrClosed):
		return msg
	}
	// Anything else (TLS, a reset, a limit) may help with troubleshooting;
	// drop the WebSocket library's "failed to ...: " wrapping.
	cause := e.err.Error()
	for strings.HasPrefix(cause, "failed to ") {
		_, rest, ok := strings.Cut(cause, ": ")
		if !ok {
			break
		}
		cause = rest
	}
	return fmt.Sprintf("%s (%s)", msg, cause)
}

func (e connLost) Unwrap() error { return e.err }

// recv returns the next frame, turning error frames into serverError.
func recv(ctx context.Context, ws *websocket.Conn) (frame, error) {
	var f frame
	_, data, err := ws.Read(ctx)
	if err != nil {
		if ctx.Err() != nil {
			return f, ctx.Err()
		}
		return f, connLost{err}
	}
	if err := json.Unmarshal(data, &f); err != nil {
		return f, fmt.Errorf("unexpected reply from the pairing server")
	}
	if f.Op == opError {
		return f, &serverError{code: f.Code, reason: f.Reason}
	}
	return f, nil
}

func recvMsg(ctx context.Context, ws *websocket.Conn) ([]byte, error) {
	f, err := recv(ctx, ws)
	if err != nil {
		return nil, err
	}
	if f.Op != opMsg {
		return nil, fmt.Errorf("unexpected reply from the pairing server")
	}
	return f.Body, nil
}
