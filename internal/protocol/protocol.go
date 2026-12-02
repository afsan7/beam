// Package protocol defines Beam's versioned wire protocol: the control and lane
// data channel labels, the JSON control messages, the transfer manifest, and the
// limits a peer enforces before acting on anything the other side sends.
//
// A session runs over up to MaxLanes peer connections. The first, set up
// through the user's signaling, carries the ordered "control" channel and
// "lane-0"; each extra connection N is negotiated in-band and carries only
// "lane-N":
//
//	both:     hello{v}
//	sender:   manifest{count,total,entries,last} (one or more pages)
//	receiver: resume{offers,last} pages, when it kept part of an earlier
//	          attempt (see resume.go), then accept | reject{reason}
//	sender:   skip{skips,last} pages, in answer to resume pages
//	sender:   peer_offer{conn,sdp} per extra connection; receiver: peer_answer{conn,sdp}
//	sender:   on any lane, per file segment: begin{id,offset}, binary chunks,
//	          end{id,offset,sha256}
//	receiver: ack{id} once every segment of the file is verified, its data has
//	          been synced to storage, and it has been published under its
//	          final name (keepalive while a slow sync is in progress)
//	sender:   done, once every file is acknowledged
//	either:   error{reason} aborts the session
//
// Files are split into SegmentSize segments so one large file can use several
// connections at once.
package protocol

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
)

// Version is the wire protocol version. Peers must match exactly.
const Version = 5

// Channel labels.
const (
	ControlLabel = "control"
	LanePrefix   = "lane-"
)

// Limits. Receivers reject peer input that exceeds them.
const (
	// MaxLanes bounds the number of lanes, which is also the number of peer
	// connections: lane N travels on connection N.
	MaxLanes = 8
	// ChunkSize is the payload size of each binary data message.
	ChunkSize = 64 << 10
	// SegmentSize is the unit a file is split into; each segment is sent on
	// one lane and verified on its own. The last segment may be shorter.
	SegmentSize = 32 << 20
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
	// MaxCandidates bounds the ICE candidates one side sends for one
	// connection, MaxCandidatesPerMessage those in one message, and
	// MaxCandidateMessages the messages that carry them. MaxCandidateLen
	// bounds one candidate line.
	MaxCandidates           = 128
	MaxCandidatesPerMessage = 32
	MaxCandidateMessages    = 10
	MaxCandidateLen         = 512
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
	// TypePeerOffer and TypePeerAnswer negotiate extra connections in-band.
	TypePeerOffer  Type = "peer_offer"
	TypePeerAnswer Type = "peer_answer"
	// TypePeerCandidates carries ICE candidates for an extra connection as
	// they are found, after its offer or answer ("trickle ICE"); Last marks
	// the final message for that connection and direction.
	TypePeerCandidates Type = "peer_candidates"
	// TypeResume and TypeSkip negotiate resuming an interrupted transfer.
	TypeResume Type = "resume"
	TypeSkip   Type = "skip"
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

	// peer_offer, peer_answer, peer_candidates (with Last)
	Conn       int      `json:"conn,omitempty"`
	SDP        string   `json:"sdp,omitempty"`
	Candidates []string `json:"candidates,omitempty"`

	// resume, skip (paged with Last)
	Offers []ResumeOffer `json:"offers,omitempty"`
	Skips  []Skip        `json:"skips,omitempty"`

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
	case TypeResume, TypeSkip:
		// Contents are checked against the manifest by ValidateOffers and
		// ValidateSkips once every page has arrived.
	case TypePeerOffer, TypePeerAnswer:
		if m.Conn < 1 || m.Conn >= MaxLanes {
			return m, protocolErrorf("%s for connection %d out of range", m.T, m.Conn)
		}
		if m.SDP == "" {
			return m, protocolErrorf("%s without a session description", m.T)
		}
	case TypePeerCandidates:
		if m.Conn < 1 || m.Conn >= MaxLanes {
			return m, protocolErrorf("%s for connection %d out of range", m.T, m.Conn)
		}
		if err := ValidCandidates(m.Candidates); err != nil {
			return m, err
		}
		if len(m.Candidates) == 0 && !m.Last {
			return m, protocolErrorf("%s without candidates", m.T)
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

// ValidCandidates checks one message's worth of ICE candidate lines: at most
// MaxCandidatesPerMessage, each non-empty, at most MaxCandidateLen bytes, and
// plain printable text. What a line means is left to the ICE agent.
func ValidCandidates(cands []string) error {
	if len(cands) > MaxCandidatesPerMessage {
		return protocolErrorf("%d candidates in one message, over the limit of %d", len(cands), MaxCandidatesPerMessage)
	}
	for _, c := range cands {
		if c == "" || len(c) > MaxCandidateLen {
			return protocolErrorf("invalid candidate length %d", len(c))
		}
		for i := 0; i < len(c); i++ {
			if c[i] < 0x20 || c[i] >= 0x7f {
				return protocolErrorf("candidate contains a non-printable byte")
			}
		}
	}
	return nil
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

// Segments returns how many segments a file of the given size is sent in.
// An empty file is one empty segment.
func Segments(size int64) int {
	if size <= 0 {
		return 1
	}
	return int((size + SegmentSize - 1) / SegmentSize)
}

// SegmentLen returns the length of the segment of a size-byte file that
// starts at offset.
func SegmentLen(size, offset int64) int64 {
	return min(SegmentSize, size-offset)
}

// ValidSegment reports whether offset starts a segment of a size-byte file.
func ValidSegment(size, offset int64) bool {
	if offset%SegmentSize != 0 {
		return false
	}
	return offset < size || (size == 0 && offset == 0)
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
		}
	}
	if sum != m.Total {
		return protocolErrorf("manifest total %d does not match the sum of file sizes %d", m.Total, sum)
	}
	keys := make([]string, 0, len(m.Entries))
	var fileKeys []string
	original := make(map[string]string, len(m.Entries))
	for _, e := range m.Entries {
		k := foldPath(e.Path)
		keys = append(keys, k)
		original[k] = e.Path
		if !e.Dir {
			fileKeys = append(fileKeys, k)
		}
	}
	if file, other, ok := PrefixConflict(fileKeys, keys); ok {
		return protocolErrorf("%q is listed as a file and as a parent of %q", SanitizeText(original[file]), SanitizeText(original[other]))
	}
	return nil
}

// PrefixConflict reports a key in files that is also a folder on the path of
// a key in all (all includes files): some key in all starts with it plus
// "/". It sorts all, and costs O(n log n) comparisons rather than one lookup
// per ancestor of every path.
func PrefixConflict(files, all []string) (file, other string, ok bool) {
	sorted := append([]string(nil), all...)
	sort.Strings(sorted)
	for _, f := range files {
		prefix := f + "/"
		if i := sort.SearchStrings(sorted, prefix); i < len(sorted) && strings.HasPrefix(sorted[i], prefix) {
			return f, sorted[i], true
		}
	}
	return "", "", false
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
