// Package rendezvous lets two Beam peers find each other with a short code
// such as "7-harbor-lantern" through a small self-hosted server.
//
// The sender opens a mailbox and gets a nameplate (the number); the code is
// the nameplate plus two random words. The receiver joins with the code. The
// server pairs the two connections, relays opaque messages between them,
// and forgets the nameplate. The peers then run the CPace password-
// authenticated key exchange with the whole code as the password, confirm
// they derived the same key, and seal everything else with
// ChaCha20-Poly1305. The server never sees anything it could use: a wrong
// code fails the confirmation, and the nameplate is already spent, so each
// code allows exactly one guess.
package rendezvous

import (
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"strconv"
	"strings"
)

// Version is the rendezvous protocol version spoken by clients and server.
const Version = 1

// Limits enforced by the server and the client.
const (
	// MaxBody bounds one relayed message.
	MaxBody = 32 << 10
	// maxFrame bounds one WebSocket message, a JSON frame with a base64 body.
	maxFrame = 64 << 10
	// MaxMessages bounds the messages relayed in one session.
	MaxMessages = 64
)

// Frame operations.
const (
	opOpen   = "open"   // client: host a new code
	opOpened = "opened" // server: the nameplate for it
	opJoin   = "join"   // client: join the code with this nameplate
	opPaired = "paired" // server: both sides are connected
	opMsg    = "msg"    // either: a message to relay to the peer
	opError  = "error"  // server: why the connection is ending
	// opMeet asks to meet the other device of a saved pair at a mailbox:
	// the first to arrive waits (and is told opOpened), the second joins.
	opMeet = "meet"
)

// Roles at a mailbox: the server pairs a sender only with a receiver.
const (
	roleSend    = "send"
	roleReceive = "receive"
)

// frame is the JSON object sent over the WebSocket in both directions.
type frame struct {
	Op        string `json:"op"`
	Version   int    `json:"v,omitempty"`
	Nameplate int    `json:"nameplate,omitempty"`
	Mailbox   string `json:"mailbox,omitempty"`
	Role      string `json:"role,omitempty"` // with opMeet: roleSend or roleReceive
	Body      []byte `json:"body,omitempty"`
	Code      string `json:"code,omitempty"` // with opError, one of the err* codes
	Reason    string `json:"reason,omitempty"`
}

// Error codes in server error frames.
const (
	errUnknownCode = "unknown_code"
	errExpired     = "expired"
	errBusy        = "busy"
	errVersion     = "version"
	errRequest     = "request"
)

// validMailbox reports whether id is a mailbox id: 32 lowercase hex
// digits, as derived from a saved pair's secret.
func validMailbox(id string) bool {
	if len(id) != 32 {
		return false
	}
	for _, c := range id {
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

// ErrBadCode means a code is not in the form "number-word-word".
var ErrBadCode = errors.New("not a Beam code (it should look like 7-harbor-lantern)")

// newCode returns a code for nameplate with two random words.
func newCode(nameplate int) (string, error) {
	var b [2]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return fmt.Sprintf("%d-%s-%s", nameplate, words[b[0]], words[b[1]]), nil
}

// ParseCode normalizes a code typed by a person (any case, spaces or dashes)
// and returns it with its nameplate.
func ParseCode(s string) (code string, nameplate int, err error) {
	fields := strings.FieldsFunc(strings.ToLower(strings.TrimSpace(s)), func(r rune) bool {
		return r == '-' || r == ' ' || r == '\t'
	})
	if len(fields) != 3 {
		return "", 0, ErrBadCode
	}
	n, err := strconv.Atoi(fields[0])
	if err != nil || n <= 0 || n > maxNameplate || strconv.Itoa(n) != fields[0] {
		return "", 0, ErrBadCode
	}
	for _, w := range fields[1:] {
		if !isWord(w) {
			return "", 0, fmt.Errorf("%w: %q is not one of the code words; check the spelling", ErrBadCode, w)
		}
	}
	return fmt.Sprintf("%d-%s-%s", n, fields[1], fields[2]), n, nil
}

// maxNameplate bounds nameplates (and so the number of waiting codes).
const maxNameplate = 99999

func isWord(w string) bool {
	for _, x := range words {
		if x == w {
			return true
		}
	}
	return false
}

// nonce returns the AEAD nonce for message number n in one direction. Each
// direction has its own key, so counters never collide.
func nonce(n uint64) []byte {
	var b [12]byte
	binary.BigEndian.PutUint64(b[4:], n)
	return b[:]
}
