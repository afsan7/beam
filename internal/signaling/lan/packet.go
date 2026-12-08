package lan

import (
	"bytes"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"io"
)

// Wire format: one compact JSON object per UDP datagram, at most maxPacket
// bytes ([]byte fields are standard base64):
//
//	{"beam":1,"port":51234,"code":42,"id":"<8 bytes>"}
//	{"beam":1,"port":51234,"nonce":"<16 bytes>","tags":["<16 bytes>",...]}
//	{"beam":1,"query":true}
//
// A finder sends a query when it starts listening, and announcers answer it
// with an extra round of announcements at once, so the finder need not wait
// for the next scheduled one. A query says nothing about what is wanted.
//
// id is random per Announce call. It lets FindCode tell one multi-homed
// announcer (the same packet arriving from several of its addresses) from
// two announcers that picked the same nameplate. Mailbox packets carry no
// id, so nothing in them stays the same between packets except the port.
const (
	version   = 1
	maxPacket = 1200
	idSize    = 8
	nonceSize = 16
	tagSize   = 16
)

// tagLabel separates mailbox tags from any other use of the keys.
var tagLabel = []byte("beam-lan-v1")

type packet struct {
	Beam  int      `json:"beam"`
	Port  int      `json:"port"`
	Code  int      `json:"code,omitempty"`
	ID    []byte   `json:"id,omitempty"`
	Nonce []byte   `json:"nonce,omitempty"`
	Tags  [][]byte `json:"tags,omitempty"`
	Query bool     `json:"query,omitempty"`
}

// encodeQuery builds a query.
func encodeQuery() []byte {
	b, _ := json.Marshal(packet{Beam: version, Query: true}) // cannot fail
	return b
}

// tag is the first tagSize bytes of HMAC-SHA256(key, tagLabel || nonce).
func tag(key, nonce []byte) []byte {
	m := hmac.New(sha256.New, key)
	m.Write(tagLabel)
	m.Write(nonce)
	return m.Sum(nil)[:tagSize]
}

// encodeCode builds a code announcement.
func encodeCode(port, nameplate int, id []byte) []byte {
	b, _ := json.Marshal(packet{Beam: version, Port: port, Code: nameplate, ID: id}) // cannot fail
	return b
}

// encodeMailbox builds a mailbox announcement with a fresh nonce, so no two
// packets share a nonce or tags.
func encodeMailbox(port int, keys [][]byte) []byte {
	nonce := make([]byte, nonceSize)
	rand.Read(nonce) // never fails
	tags := make([][]byte, len(keys))
	for i, k := range keys {
		tags[i] = tag(k, nonce)
	}
	b, _ := json.Marshal(packet{Beam: version, Port: port, Nonce: nonce, Tags: tags}) // cannot fail
	return b
}

// parse decodes and validates a received datagram. Anything another version
// might send, and anything malformed, is rejected rather than guessed at.
func parse(b []byte) (packet, bool) {
	var p packet
	if len(b) > maxPacket {
		return p, false
	}
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	if dec.Decode(&p) != nil {
		return packet{}, false
	}
	// Exactly one JSON value, nothing after it.
	if dec.Decode(new(json.RawMessage)) != io.EOF {
		return packet{}, false
	}
	if p.Beam != version {
		return packet{}, false
	}
	if p.Query {
		if p.Port != 0 || p.Code != 0 || p.ID != nil || p.Nonce != nil || p.Tags != nil {
			return packet{}, false
		}
		return p, true
	}
	if p.Port < 1 || p.Port > 65535 {
		return packet{}, false
	}
	if p.Code != 0 {
		if p.Code < 1 || p.Code > maxNameplate || len(p.ID) != idSize ||
			p.Nonce != nil || p.Tags != nil {
			return packet{}, false
		}
		return p, true
	}
	if p.ID != nil || len(p.Nonce) != nonceSize || len(p.Tags) == 0 || len(p.Tags) > MaxKeys {
		return packet{}, false
	}
	for _, t := range p.Tags {
		if len(t) != tagSize {
			return packet{}, false
		}
	}
	return p, true
}

// hasKey reports whether p carries a tag for key.
func (p packet) hasKey(key []byte) bool {
	if len(p.Nonce) != nonceSize {
		return false
	}
	want := tag(key, p.Nonce)
	found := false
	for _, t := range p.Tags {
		// Check every tag (no early exit) so timing does not reveal which
		// position matched.
		if hmac.Equal(t, want) {
			found = true
		}
	}
	return found
}
