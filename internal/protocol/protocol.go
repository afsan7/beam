// Package protocol defines Beam's versioned wire protocol: the control and lane
// data channel labels, the JSON control messages, the transfer manifest, and the
// limits a peer enforces before acting on anything the other side sends.
//
// A session runs over one ordered "control" channel and up to MaxLanes ordered
// "lane-N" channels:
//
//	both:     hello{v}
//	sender:   manifest{count,total,entries,last} (one or more pages)
//	receiver: accept | reject{reason}
//	sender:   on a lane, per file: begin{id,offset}, binary chunks, end{id,sha256}
//	receiver: ack{id} after the file is flushed, verified, and published
//	          (keepalive while a slow flush is in progress)
//	sender:   done, once every file is acknowledged
//	either:   error{reason} aborts the session
package protocol

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
)

// Version is the wire protocol version. Peers must match exactly.
const Version = 2

// Channel labels.
const (
	ControlLabel = "control"
	LanePrefix   = "lane-"
)

// Limits. Receivers reject peer input that exceeds them.
const (
	// MaxLanes bounds the number of concurrent file channels.
	MaxLanes = 16
	// ChunkSize is the payload size of each binary data message.
	ChunkSize = 64 << 10
	// MaxTextMessage bounds any text (JSON) message on any channel.
	MaxTextMessage = 64 << 10
	// manifestPageBudget is the target encoded size of one manifest page,
	// leaving headroom under MaxTextMessage for the envelope.
	manifestPageBudget = 48 << 10
	// MaxEntries bounds the number of manifest entries in one transfer.
	MaxEntries = 1 << 20
	// MaxPathLen bounds the byte length of a manifest path.
	MaxPathLen = 4096
	// MaxComponentLen bounds one path component, matching common filesystems.
	MaxComponentLen = 255
	// MaxTotalSize bounds the declared size of one transfer (1 PiB).
	MaxTotalSize = 1 << 50
	// MaxReasonLen bounds the free-text reason in reject and error messages.
	MaxReasonLen = 1024
)

// Type identifies a control message.
type Type string

// Message types.
const (
	TypeHello    Type = "hello"
	TypeManifest Type = "manifest"
	TypeAccept   Type = "accept"
	TypeReject   Type = "reject"
	TypeBegin    Type = "begin"
	TypeEnd      Type = "end"
	TypeAck      Type = "ack"
	TypeDone     Type = "done"
	TypeError    Type = "error"
	// TypeKeepalive tells the peer that a slow local step, such as syncing a
	// large file to disk, is still in progress. It carries no other meaning.
	TypeKeepalive Type = "keepalive"
)

// Message is the JSON envelope for every text message. Only the fields that
// belong to its Type are meaningful.
type Message struct {
	T Type `json:"t"`

	// hello
	Version int `json:"v,omitempty"`

	// manifest page
	Count   int     `json:"count,omitempty"`
	Total   int64   `json:"total,omitempty"`
	Entries []Entry `json:"entries,omitempty"`
	Last    bool    `json:"last,omitempty"`

	// begin, end, ack
	ID     int    `json:"id,omitempty"`
	Offset int64  `json:"offset,omitempty"`
	SHA256 string `json:"sha256,omitempty"`

	// reject, error
	Reason string `json:"reason,omitempty"`
}

// Entry describes one file or directory in the manifest.
type Entry struct {
	// ID is the entry's index in the manifest.
	ID int `json:"id"`
	// Path is a clean, relative, slash-separated path (see ValidatePath).
	Path string `json:"path"`
	// Size is the file length in bytes; always zero for directories.
	Size int64 `json:"size"`
	// Mode holds permission bits only.
	Mode uint32 `json:"mode"`
	// MTime is the modification time in Unix nanoseconds.
	MTime int64 `json:"mtime"`
	// Dir marks a directory entry.
	Dir bool `json:"dir,omitempty"`
}

// Manifest is the complete, validated list of entries in a transfer.
type Manifest struct {
	Entries []Entry
	Total   int64
}

// Files returns the number of file (non-directory) entries.
func (m Manifest) Files() int {
	n := 0
	for _, e := range m.Entries {
		if !e.Dir {
			n++
		}
	}
	return n
}

// ErrProtocol wraps every violation of the wire protocol by the peer.
var ErrProtocol = errors.New("protocol violation")

func protocolErrorf(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrProtocol, fmt.Sprintf(format, args...))
}

// Encode marshals m, enforcing MaxTextMessage.
func Encode(m Message) ([]byte, error) {
	data, err := json.Marshal(m)
	if err != nil {
		return nil, err
	}
	if len(data) > MaxTextMessage {
		return nil, fmt.Errorf("%s message is %d bytes, over the %d-byte limit", m.T, len(data), MaxTextMessage)
	}
	return data, nil
}

// Decode parses one text message and checks the fields its type requires.
func Decode(data []byte) (Message, error) {
	var m Message
	if len(data) > MaxTextMessage {
		return m, protocolErrorf("text message is %d bytes, over the %d-byte limit", len(data), MaxTextMessage)
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	if err := dec.Decode(&m); err != nil {
		return m, protocolErrorf("malformed message: %v", err)
	}
	if dec.More() {
		return m, protocolErrorf("trailing data after message")
	}
	switch m.T {
	case TypeHello, TypeAccept, TypeDone, TypeKeepalive:
	case TypeManifest:
		if m.Count < 0 || m.Count > MaxEntries {
			return m, protocolErrorf("manifest count %d out of range", m.Count)
		}
	case TypeBegin, TypeEnd, TypeAck:
		if m.ID < 0 || m.ID >= MaxEntries {
			return m, protocolErrorf("%s id %d out of range", m.T, m.ID)
		}
		if m.Offset < 0 {
			return m, protocolErrorf("%s offset %d is negative", m.T, m.Offset)
		}
		if m.T == TypeEnd && !isHexSHA256(m.SHA256) {
			return m, protocolErrorf("end for id %d has malformed sha256", m.ID)
		}
	case TypeReject, TypeError:
		if len(m.Reason) > MaxReasonLen {
			m.Reason = m.Reason[:MaxReasonLen]
		}
		m.Reason = SanitizeText(m.Reason)
	default:
		return m, protocolErrorf("unknown message type %q", m.T)
	}
	return m, nil
}

func isHexSHA256(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}

// SanitizeText replaces control and bidirectional-override characters so
// peer-supplied text cannot inject terminal escape sequences or display
// misleadingly when printed.
func SanitizeText(s string) string {
	return strings.Map(func(r rune) rune {
		if isControl(r) || isBidiControl(r) {
			return '?'
		}
		return r
	}, strings.ToValidUTF8(s, "?"))
}

func isControl(r rune) bool {
	return r < 0x20 || r == 0x7f || (r >= 0x80 && r < 0xa0)
}

// isBidiControl reports Unicode bidirectional formatting characters, which can
// make a name such as "invoice\u202Efdp.exe" display as "invoiceexe.pdf".
func isBidiControl(r rune) bool {
	switch {
	case r == 0x061c, r == 0x200e, r == 0x200f:
		return true
	case r >= 0x202a && r <= 0x202e:
		return true
	case r >= 0x2066 && r <= 0x2069:
		return true
	}
	return false
}

// LaneLabel returns the data channel label for lane i.
func LaneLabel(i int) string {
	return LanePrefix + strconv.Itoa(i)
}

// ParseLaneLabel returns the lane index encoded in label, or an error if label
// is not a canonical lane label below MaxLanes.
func ParseLaneLabel(label string) (int, error) {
	digits, ok := strings.CutPrefix(label, LanePrefix)
	if !ok || digits == "" || len(digits) > 2 || (len(digits) > 1 && digits[0] == '0') {
		return 0, protocolErrorf("unexpected data channel %q", label)
	}
	n, err := strconv.Atoi(digits)
	if err != nil || n < 0 || n >= MaxLanes || strconv.Itoa(n) != digits {
		return 0, protocolErrorf("unexpected data channel %q", label)
	}
	return n, nil
}

// ManifestPages splits m into manifest messages, each within MaxTextMessage.
// An empty manifest still produces one (final) page.
func ManifestPages(m Manifest) ([]Message, error) {
	var pages []Message
	page := Message{T: TypeManifest, Count: len(m.Entries), Total: m.Total}
	size := 0
	for _, e := range m.Entries {
		data, err := json.Marshal(e)
		if err != nil {
			return nil, err
		}
		if len(page.Entries) > 0 && size+len(data)+1 > manifestPageBudget {
			pages = append(pages, page)
			page = Message{T: TypeManifest, Count: len(m.Entries), Total: m.Total}
			size = 0
		}
		page.Entries = append(page.Entries, e)
		size += len(data) + 1
	}
	page.Last = true
	pages = append(pages, page)
	for _, p := range pages {
		if _, err := Encode(p); err != nil {
			return nil, err
		}
	}
	return pages, nil
}

// ManifestCollector assembles manifest pages received from a peer.
type ManifestCollector struct {
	count   int
	total   int64
	started bool
	entries []Entry
}

// Add consumes one page. It reports done once the final page has arrived and
// the assembled manifest has passed ValidateManifest.
func (c *ManifestCollector) Add(page Message) (Manifest, bool, error) {
	if page.T != TypeManifest {
		return Manifest{}, false, protocolErrorf("expected manifest, got %q", page.T)
	}
	if !c.started {
		c.started, c.count, c.total = true, page.Count, page.Total
	} else if page.Count != c.count || page.Total != c.total {
		return Manifest{}, false, protocolErrorf("manifest pages disagree on count or total")
	}
	if len(c.entries)+len(page.Entries) > c.count {
		return Manifest{}, false, protocolErrorf("manifest has more entries than its declared count %d", c.count)
	}
	c.entries = append(c.entries, page.Entries...)
	if !page.Last {
		return Manifest{}, false, nil
	}
	m := Manifest{Entries: c.entries, Total: c.total}
	if len(m.Entries) != c.count {
		return Manifest{}, false, protocolErrorf("manifest declared %d entries but sent %d", c.count, len(m.Entries))
	}
	if err := ValidateManifest(m); err != nil {
		return Manifest{}, false, err
	}
	return m, true, nil
}

// ValidateManifest checks entry ids, paths, sizes, and the declared total.
// Every entry's parent directories must either be implicit (not listed) or be
// listed as directory entries; a file may not also be a parent of another path.
func ValidateManifest(m Manifest) error {
	if len(m.Entries) > MaxEntries {
		return protocolErrorf("manifest has %d entries, over the %d limit", len(m.Entries), MaxEntries)
	}
	if m.Total < 0 || m.Total > MaxTotalSize {
		return protocolErrorf("manifest total %d out of range", m.Total)
	}
	seen := make(map[string]bool, len(m.Entries))
	files := make(map[string]bool, len(m.Entries))
	var sum int64
	for i, e := range m.Entries {
		if e.ID != i {
			return protocolErrorf("manifest entry %d has id %d", i, e.ID)
		}
		if err := ValidatePath(e.Path); err != nil {
			return fmt.Errorf("manifest entry %d: %w", i, err)
		}
		key := foldPath(e.Path)
		if seen[key] {
			return protocolErrorf("manifest lists %q more than once", e.Path)
		}
		seen[key] = true
		if e.Dir {
			if e.Size != 0 {
				return protocolErrorf("directory %q has nonzero size", e.Path)
			}
		} else {
			if e.Size < 0 || e.Size > MaxTotalSize {
				return protocolErrorf("file %q has size %d out of range", e.Path, e.Size)
			}
			sum += e.Size
			if sum > MaxTotalSize {
				return protocolErrorf("manifest total exceeds %d bytes", int64(MaxTotalSize))
			}
			files[key] = true
		}
	}
	if sum != m.Total {
		return protocolErrorf("manifest total %d does not match the sum of file sizes %d", m.Total, sum)
	}
	for _, e := range m.Entries {
		for dir := parentDir(e.Path); dir != ""; dir = parentDir(dir) {
			if files[foldPath(dir)] {
				return protocolErrorf("%q is listed as a file and as a parent of %q", dir, e.Path)
			}
		}
	}
	return nil
}

// foldPath maps paths that collide on case-insensitive filesystems together.
func foldPath(p string) string { return strings.ToLower(p) }

func parentDir(p string) string {
	i := strings.LastIndexByte(p, '/')
	if i < 0 {
		return ""
	}
	return p[:i]
}

// ValidatePath accepts only clean, relative, slash-separated paths with no
// empty, ".", or ".." components and no control or bidirectional formatting
// characters. Platform-specific
// naming rules (for example Windows reserved names) are the receiver's job.
func ValidatePath(p string) error {
	switch {
	case p == "":
		return protocolErrorf("empty path")
	case len(p) > MaxPathLen:
		return protocolErrorf("path is longer than %d bytes", MaxPathLen)
	case strings.ToValidUTF8(p, "") != p:
		return protocolErrorf("path %q is not valid UTF-8", SanitizeText(p))
	case p[0] == '/':
		return protocolErrorf("path %q is absolute", SanitizeText(p))
	}
	for c := range strings.SplitSeq(p, "/") {
		if err := validateComponent(c); err != nil {
			return protocolErrorf("path %q: %v", SanitizeText(p), err)
		}
	}
	return nil
}

func validateComponent(c string) error {
	switch {
	case c == "":
		return errors.New("empty path component")
	case c == "." || c == "..":
		return fmt.Errorf("%q component", c)
	case len(c) > MaxComponentLen:
		return fmt.Errorf("component longer than %d bytes", MaxComponentLen)
	}
	for _, r := range c {
		switch {
		case isControl(r):
			return errors.New("control character")
		case isBidiControl(r):
			return errors.New("bidirectional formatting character")
		}
	}
	return nil
}
