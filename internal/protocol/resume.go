package protocol

import (
	"encoding/json"
	"fmt"
)

// Resuming an interrupted transfer. Before accept, a receiver that kept
// pieces of an earlier attempt at the same manifest sends resume pages
// offering, per file, the SHA-256 of each segment it already holds (read back
// from its disk), and whether the file was already saved. The sender hashes
// the same segments of its own files and answers after accept with skip
// pages naming the segments it will not send. A saved file is skipped whole
// or not at all; only offered segments may be skipped.

// SegmentHash is the SHA-256 of the segment at Offset.
type SegmentHash struct {
	Offset int64  `json:"offset"`
	SHA256 string `json:"sha256"`
}

// ResumeOffer lists what a receiver already holds of one file.
type ResumeOffer struct {
	ID       int           `json:"id"`
	Saved    bool          `json:"saved,omitempty"`
	Segments []SegmentHash `json:"segments"`
}

// Skip names segments of one file the sender will not send.
type Skip struct {
	ID      int     `json:"id"`
	Offsets []int64 `json:"offsets"`
}

// maxFileSegments is the most segments any file can have (MaxTotalSize).
const maxFileSegments = MaxTotalSize / SegmentSize

// Per-item limits that keep each paged item well inside a page; a large
// file's offer or skip is split into several items with the same ID.
const (
	maxSegmentsPerItem = 256
	maxOffsetsPerItem  = 2048
)

// ResumePages splits offers into resume messages; at least one, the last
// marked Last. Use MergeOffers on the receiving side.
func ResumePages(offers []ResumeOffer) ([]Message, error) {
	var items []ResumeOffer
	for _, o := range offers {
		segs := o.Segments
		for {
			n := min(len(segs), maxSegmentsPerItem)
			items = append(items, ResumeOffer{ID: o.ID, Saved: o.Saved, Segments: segs[:n]})
			segs = segs[n:]
			if len(segs) == 0 {
				break
			}
		}
	}
	return pages(items, func(page []ResumeOffer, last bool) Message {
		return Message{T: TypeResume, Offers: page, Last: last}
	})
}

// SkipPages splits skips into skip messages; at least one, the last marked
// Last. Use MergeSkips on the receiving side.
func SkipPages(skips []Skip) ([]Message, error) {
	var items []Skip
	for _, s := range skips {
		offs := s.Offsets
		for {
			n := min(len(offs), maxOffsetsPerItem)
			items = append(items, Skip{ID: s.ID, Offsets: offs[:n]})
			offs = offs[n:]
			if len(offs) == 0 {
				break
			}
		}
	}
	return pages(items, func(page []Skip, last bool) Message {
		return Message{T: TypeSkip, Skips: page, Last: last}
	})
}

// MergeOffers joins the items of one file that ResumePages split, in order
// of first appearance. Items for one file must agree on Saved.
func MergeOffers(items []ResumeOffer) ([]ResumeOffer, error) {
	index := map[int]int{}
	var out []ResumeOffer
	for _, it := range items {
		i, ok := index[it.ID]
		if !ok {
			index[it.ID] = len(out)
			out = append(out, ResumeOffer{ID: it.ID, Saved: it.Saved})
			i = len(out) - 1
		}
		if out[i].Saved != it.Saved {
			return nil, protocolErrorf("resume offer for file %d is inconsistent", it.ID)
		}
		out[i].Segments = append(out[i].Segments, it.Segments...)
		if len(out[i].Segments) > maxFileSegments {
			return nil, protocolErrorf("resume offer for file %d is too long", it.ID)
		}
	}
	return out, nil
}

// MergeSkips joins the items of one file that SkipPages split.
func MergeSkips(items []Skip) ([]Skip, error) {
	index := map[int]int{}
	var out []Skip
	for _, it := range items {
		i, ok := index[it.ID]
		if !ok {
			index[it.ID] = len(out)
			out = append(out, Skip{ID: it.ID})
			i = len(out) - 1
		}
		out[i].Offsets = append(out[i].Offsets, it.Offsets...)
		if len(out[i].Offsets) > maxFileSegments {
			return nil, protocolErrorf("skip for file %d is too long", it.ID)
		}
	}
	return out, nil
}

func pages[T any](items []T, build func([]T, bool) Message) ([]Message, error) {
	var out []Message
	var page []T
	size := 0
	for _, it := range items {
		data, err := json.Marshal(it)
		if err != nil {
			return nil, err
		}
		if len(data)+256 > manifestPageBudget {
			return nil, fmt.Errorf("resume entry too large")
		}
		if len(page) > 0 && size+len(data)+1 > manifestPageBudget {
			out = append(out, build(page, false))
			page, size = nil, 0
		}
		page = append(page, it)
		size += len(data) + 1
	}
	out = append(out, build(page, true))
	for _, m := range out {
		if _, err := Encode(m); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// ValidateOffers checks offers against the manifest: known file entries, each
// at most once, with distinct valid segment offsets and well-formed hashes. A
// saved file must offer every segment.
func ValidateOffers(m Manifest, offers []ResumeOffer) error {
	seen := make(map[int]bool, len(offers))
	for _, o := range offers {
		if o.ID < 0 || o.ID >= len(m.Entries) || m.Entries[o.ID].Dir {
			return protocolErrorf("resume offer for unknown file %d", o.ID)
		}
		if seen[o.ID] {
			return protocolErrorf("resume offer for file %d repeated", o.ID)
		}
		seen[o.ID] = true
		size := m.Entries[o.ID].Size
		if len(o.Segments) > Segments(size) {
			return protocolErrorf("resume offer for file %d has too many segments", o.ID)
		}
		if o.Saved && len(o.Segments) != Segments(size) {
			return protocolErrorf("resume offer for saved file %d is incomplete", o.ID)
		}
		offsets := make(map[int64]bool, len(o.Segments))
		for _, s := range o.Segments {
			if !ValidSegment(size, s.Offset) || offsets[s.Offset] || !isHexSHA256(s.SHA256) {
				return protocolErrorf("resume offer for file %d has an invalid segment", o.ID)
			}
			offsets[s.Offset] = true
		}
	}
	return nil
}

// ValidateSkips checks the sender's skips against the receiver's offers:
// only offered segments, each at most once, and a saved file all or nothing.
func ValidateSkips(offers []ResumeOffer, skips []Skip) error {
	byID := make(map[int]ResumeOffer, len(offers))
	for _, o := range offers {
		byID[o.ID] = o
	}
	seen := make(map[int]bool, len(skips))
	for _, s := range skips {
		o, ok := byID[s.ID]
		if !ok || seen[s.ID] {
			return protocolErrorf("skip for file %d that was not offered, or repeated", s.ID)
		}
		seen[s.ID] = true
		offered := make(map[int64]bool, len(o.Segments))
		for _, seg := range o.Segments {
			offered[seg.Offset] = true
		}
		used := make(map[int64]bool, len(s.Offsets))
		for _, off := range s.Offsets {
			if !offered[off] || used[off] {
				return protocolErrorf("skip for file %d names a segment that was not offered", s.ID)
			}
			used[off] = true
		}
		if o.Saved && len(s.Offsets) != 0 && len(s.Offsets) != len(o.Segments) {
			return protocolErrorf("skip for saved file %d is partial", s.ID)
		}
	}
	return nil
}
