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
	f, err := recv(ctx, h.ws)
	if err != nil {
		return nil, err
	}
	if f.Op != opPaired {
		return nil, fmt.Errorf("unexpected reply from the pairing server")
	}
	msgA, state, err := cpace.Start(h.code, contextInfo(h.nameplate))
	if err != nil {
		return nil, err
	}
	if err := send(ctx, h.ws, frame{Op: opMsg, Body: msgA}); err != nil {
		return nil, err
	}
	msgB, err := recvMsg(ctx, h.ws)
	if err != nil {
		return nil, err
	}
	key, err := state.Finish(msgB)
	if err != nil {
		return nil, ErrCodeBurned // a malformed reply; the code is spent
	}
	ch, err := newChannel(h.ws, key, true)
	if err != nil {
		return nil, err
	}
	// The receiver confirms first; a wrong code fails here.
	got, err := ch.open(ctx)
	if errors.Is(err, errAuth) || (err == nil && !bytes.Equal(got, confirmation)) {
		_ = send(ctx, h.ws, frame{Op: opMsg, Body: mismatch})
		return nil, ErrCodeBurned
	}
	if err != nil {
		return nil, err
	}
	if err := ch.seal(ctx, confirmation); err != nil {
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
	f, err := recv(ctx, ws)
	var serverErr *serverError
	if errors.As(err, &serverErr) && serverErr.code == errUnknownCode {
		return nil, ErrWrongCode
	}
	if err != nil {
		return nil, err
	}
	if f.Op != opPaired {
		return nil, fmt.Errorf("unexpected reply from the pairing server")
	}
	msgA, err := recvMsg(ctx, ws)
	if err != nil {
		return nil, err
	}
	msgB, key, err := cpace.Exchange(code, contextInfo(nameplate), msgA)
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
	// A sender with a different code answers with a message that does not
	// authenticate.
	got, err := ch.open(ctx)
	if errors.Is(err, errAuth) || (err == nil && !bytes.Equal(got, confirmation)) {
		return nil, ErrWrongCode
	}
	if err != nil {
		return nil, err
	}
	return ch, nil
}

// contextInfo binds the key exchange to Beam, the protocol version, and the
// nameplate.
func contextInfo(nameplate int) *cpace.ContextInfo {
	return cpace.NewContextInfo("beam-sender", "beam-receiver", fmt.Appendf(nil, "beam-rendezvous-v%d nameplate=%d", Version, nameplate))
}

// Channel is an encrypted, authenticated message channel through the server.
type Channel struct {
	ws        *websocket.Conn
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
	return &Channel{ws: ws, sendAEAD: sendAEAD, recvAEAD: recvAEAD}, nil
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

// Send seals desc and sends it to the peer.
func (c *Channel) Send(ctx context.Context, desc webrtc.SessionDescription) error {
	data, err := json.Marshal(desc)
	if err != nil {
		return err
	}
	return c.seal(ctx, data)
}

// Receive returns the peer's next description.
func (c *Channel) Receive(ctx context.Context) (webrtc.SessionDescription, error) {
	var desc webrtc.SessionDescription
	data, err := c.open(ctx)
	if err != nil {
		return desc, err
	}
	if err := json.Unmarshal(data, &desc); err != nil {
		return desc, fmt.Errorf("invalid session description from the other side: %w", err)
	}
	return desc, nil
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

// recv returns the next frame, turning error frames into serverError.
func recv(ctx context.Context, ws *websocket.Conn) (frame, error) {
	var f frame
	_, data, err := ws.Read(ctx)
	if err != nil {
		if ctx.Err() != nil {
			return f, ctx.Err()
		}
		return f, fmt.Errorf("lost the connection to the pairing server or the other side: %w", err)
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
