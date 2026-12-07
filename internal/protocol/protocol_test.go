package protocol

import (
	"errors"
	"fmt"
	"strings"
	"testing"
)

func TestValidatePath(t *testing.T) {
	good := []string{
		"a.txt", "dir/a.txt", "a/b/c", ".bashrc", "Notes: Q3?.txt", "名前.txt", "family\u200d.png", "trailing.",
		"back\\slash", strings.Repeat("x", MaxComponentLen),
	}
	for _, p := range good {
		if err := ValidatePath(p); err != nil {
			t.Errorf("ValidatePath(%q) = %v, want nil", p, err)
		}
	}
	bad := []string{
		"", "/etc/passwd", "../x", "a/../b", "a/./b", ".", "..", "a//b", "a/", "x\x00y",
		"line\nbreak", "esc\x1b[31m", "c1\u009b", string([]byte{0xff, 0xfe}),
		"invoice\u202efdp.exe", "a\u2066b", "rtl\u200f",
		strings.Repeat("x", MaxComponentLen+1), strings.Repeat("a/", MaxPathLen/2+1) + "a",
	}
	for _, p := range bad {
		err := ValidatePath(p)
		if !errors.Is(err, ErrProtocol) {
			t.Errorf("ValidatePath(%q) = %v, want protocol error", p, err)
		}
	}
}

func TestDecodeValidatesFields(t *testing.T) {
	bad := []string{
		`{"t":"nope"}`,
		`{"t":"begin","id":-1}`,
		`{"t":"begin","id":1048576}`,
		`{"t":"begin","id":1,"offset":-5}`,
		`{"t":"end","id":1,"sha256":"xyz"}`,
		`{"t":"end","id":1,"sha256":"` + strings.Repeat("A", 64) + `"}`,
		`{"t":"manifest","count":-1}`,
		`{"t":"hello"} {"t":"hello"}`,
		`not json`,
		`{"t":"hello","v":"two"}`,
		strings.Repeat(" ", MaxTextMessage+1),
	}
	for _, s := range bad {
		if _, err := Decode([]byte(s)); !errors.Is(err, ErrProtocol) {
			t.Errorf("Decode(%.40q) = %v, want protocol error", s, err)
		}
	}

	m, err := Decode([]byte(`{"t":"error","reason":"bad\u001b[2Jthing"}`))
	if err != nil {
		t.Fatal(err)
	}
	if strings.ContainsRune(m.Reason, 0x1b) {
		t.Fatalf("reason was not sanitized: %q", m.Reason)
	}

	end := Message{T: TypeEnd, ID: 3, SHA256: strings.Repeat("ab", 32)}
	data, err := Encode(end)
	if err != nil {
		t.Fatal(err)
	}
	got, err := Decode(data)
	if err != nil || got.ID != 3 || got.SHA256 != end.SHA256 {
		t.Fatalf("round trip = %+v, %v", got, err)
	}
}

func TestParseLaneLabel(t *testing.T) {
	for i := 0; i < MaxLanes; i++ {
		if n, err := ParseLaneLabel(LaneLabel(i)); err != nil || n != i {
			t.Fatalf("ParseLaneLabel(%q) = %d, %v", LaneLabel(i), n, err)
		}
	}
	for _, label := range []string{"lane-", "lane-8", "lane-16", "lane-01", "lane--1", "lane-+1", "lane-999999999999", "file-0", "control"} {
		if _, err := ParseLaneLabel(label); err == nil {
			t.Errorf("ParseLaneLabel(%q) succeeded", label)
		}
	}
}

func testManifest(n int, pathLen int) Manifest {
	m := Manifest{}
	for i := 0; i < n; i++ {
		p := fmt.Sprintf("d/%0*d", pathLen, i)
		m.Entries = append(m.Entries, Entry{ID: i, Path: p, Size: int64(i), Mode: 0o644})
		m.Total += int64(i)
	}
	return m
}

func TestManifestPagesRoundTrip(t *testing.T) {
	for _, tc := range []struct{ n, pathLen int }{{0, 1}, {1, 1}, {5000, 8}, {200, 250}} {
		m := testManifest(tc.n, tc.pathLen)
		pages, err := ManifestPages(m)
		if err != nil {
			t.Fatal(err)
		}
		if tc.n > 2000 && len(pages) < 2 {
			t.Fatalf("expected %d entries to span pages, got %d page", tc.n, len(pages))
		}
		var c ManifestCollector
		var got Manifest
		var done bool
		for i, p := range pages {
			data, err := Encode(p)
			if err != nil {
				t.Fatal(err)
			}
			decoded, err := Decode(data)
			if err != nil {
				t.Fatal(err)
			}
			got, done, err = c.Add(decoded)
			if err != nil {
				t.Fatal(err)
			}
			if done != (i == len(pages)-1) {
				t.Fatalf("page %d done=%v", i, done)
			}
		}
		if len(got.Entries) != tc.n || got.Total != m.Total {
			t.Fatalf("got %d entries total %d, want %d total %d", len(got.Entries), got.Total, tc.n, m.Total)
		}
	}
}

func TestManifestCollectorRejectsInconsistentPages(t *testing.T) {
	var c ManifestCollector
	if _, _, err := c.Add(Message{T: TypeManifest, Count: 1, Entries: []Entry{{ID: 0, Path: "a"}, {ID: 1, Path: "b"}}, Last: true}); !errors.Is(err, ErrProtocol) {
		t.Fatalf("too many entries: %v", err)
	}
	c = ManifestCollector{}
	if _, _, err := c.Add(Message{T: TypeManifest, Count: 2, Entries: []Entry{{ID: 0, Path: "a"}}}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := c.Add(Message{T: TypeManifest, Count: 3, Entries: []Entry{{ID: 1, Path: "b"}}, Last: true}); !errors.Is(err, ErrProtocol) {
		t.Fatalf("count changed between pages: %v", err)
	}
	c = ManifestCollector{}
	if _, _, err := c.Add(Message{T: TypeManifest, Count: 2, Entries: []Entry{{ID: 0, Path: "a"}}, Last: true}); !errors.Is(err, ErrProtocol) {
		t.Fatalf("short manifest: %v", err)
	}
}

func TestValidateManifest(t *testing.T) {
	cases := map[string]Manifest{
		"bad id":          {Entries: []Entry{{ID: 1, Path: "a"}}},
		"duplicate":       {Entries: []Entry{{ID: 0, Path: "a"}, {ID: 1, Path: "a"}}},
		"case duplicate":  {Entries: []Entry{{ID: 0, Path: "A.txt"}, {ID: 1, Path: "a.TXT"}}},
		"total mismatch":  {Entries: []Entry{{ID: 0, Path: "a", Size: 5}}, Total: 4},
		"negative size":   {Entries: []Entry{{ID: 0, Path: "a", Size: -1}}, Total: -1},
		"dir with size":   {Entries: []Entry{{ID: 0, Path: "d", Dir: true, Size: 1}}},
		"file as parent":  {Entries: []Entry{{ID: 0, Path: "a"}, {ID: 1, Path: "a/b"}}},
		"traversal":       {Entries: []Entry{{ID: 0, Path: "../a"}}},
		"oversized total": {Entries: []Entry{{ID: 0, Path: "a", Size: MaxTotalSize}, {ID: 1, Path: "b", Size: 1}}, Total: MaxTotalSize + 1},
	}
	for name, m := range cases {
		if err := ValidateManifest(m); !errors.Is(err, ErrProtocol) {
			t.Errorf("%s: ValidateManifest = %v, want protocol error", name, err)
		}
	}
	ok := Manifest{Entries: []Entry{{ID: 0, Path: "d", Dir: true}, {ID: 1, Path: "d/a", Size: 3}, {ID: 2, Path: "e/b"}}, Total: 3}
	if err := ValidateManifest(ok); err != nil {
		t.Fatalf("valid manifest rejected: %v", err)
	}
}

func TestSanitizeTextBidi(t *testing.T) {
	if got := SanitizeText("invoice\u202efdp.exe"); got != "invoice?fdp.exe" {
		t.Fatalf("SanitizeText = %q", got)
	}
}

func TestSegments(t *testing.T) {
	cases := []struct {
		size int64
		n    int
		last int64
	}{
		{0, 1, 0}, {1, 1, 1}, {SegmentSize, 1, SegmentSize}, {SegmentSize + 1, 2, 1}, {3*SegmentSize - 5, 3, SegmentSize - 5},
	}
	for _, tc := range cases {
		if got := Segments(tc.size); got != tc.n {
			t.Errorf("Segments(%d) = %d, want %d", tc.size, got, tc.n)
		}
		lastOff := int64(tc.n-1) * SegmentSize
		if !ValidSegment(tc.size, lastOff) || SegmentLen(tc.size, lastOff) != tc.last {
			t.Errorf("last segment of %d: valid=%v len=%d, want len %d", tc.size, ValidSegment(tc.size, lastOff), SegmentLen(tc.size, lastOff), tc.last)
		}
		if ValidSegment(tc.size, int64(tc.n)*SegmentSize) || ValidSegment(tc.size, 1) && tc.size > 1 {
			t.Errorf("out-of-range or unaligned segment accepted for size %d", tc.size)
		}
	}
}

func TestDecodePeerMessages(t *testing.T) {
	for _, s := range []string{`{"t":"peer_offer","conn":0,"sdp":"x"}`, `{"t":"peer_offer","conn":8,"sdp":"x"}`, `{"t":"peer_answer","conn":1}`} {
		if _, err := Decode([]byte(s)); !errors.Is(err, ErrProtocol) {
			t.Errorf("Decode(%s) = %v, want protocol error", s, err)
		}
	}
	if m, err := Decode([]byte(`{"t":"peer_answer","conn":3,"sdp":"v=0"}`)); err != nil || m.Conn != 3 {
		t.Fatalf("valid peer_answer: %+v %v", m, err)
	}

	cand := `"candidate:1 1 udp 2130706431 127.0.0.1 9 typ host"`
	tooMany := "[" + strings.TrimSuffix(strings.Repeat(cand+",", MaxCandidatesPerMessage+1), ",") + "]"
	for _, s := range []string{
		`{"t":"peer_candidates","conn":0,"candidates":[` + cand + `]}`,
		`{"t":"peer_candidates","conn":8,"candidates":[` + cand + `]}`,
		`{"t":"peer_candidates","conn":1}`,
		`{"t":"peer_candidates","conn":1,"candidates":[""]}`,
		`{"t":"peer_candidates","conn":1,"candidates":["ab"]}`,
		`{"t":"peer_candidates","conn":1,"candidates":["` + strings.Repeat("x", MaxCandidateLen+1) + `"]}`,
		`{"t":"peer_candidates","conn":1,"candidates":` + tooMany + `}`,
	} {
		if _, err := Decode([]byte(s)); !errors.Is(err, ErrProtocol) {
			t.Errorf("Decode(%.80s) = %v, want protocol error", s, err)
		}
	}
	for _, s := range []string{
		`{"t":"peer_candidates","conn":1,"candidates":[` + cand + `]}`,
		`{"t":"peer_candidates","conn":7,"last":true}`,
	} {
		if _, err := Decode([]byte(s)); err != nil {
			t.Errorf("Decode(%s) = %v", s, err)
		}
	}
}

func TestResumeValidation(t *testing.T) {
	m := Manifest{Entries: []Entry{{ID: 0, Path: "d", Dir: true}, {ID: 1, Path: "d/a", Size: 2*SegmentSize + 5}, {ID: 2, Path: "d/b", Size: 3}}, Total: 2*SegmentSize + 8}
	h := strings.Repeat("ab", 32)
	good := []ResumeOffer{
		{ID: 1, Segments: []SegmentHash{{0, h}, {2 * SegmentSize, h}}},
		{ID: 2, Saved: true, Segments: []SegmentHash{{0, h}}},
	}
	if err := ValidateOffers(m, good); err != nil {
		t.Fatal(err)
	}
	bad := map[string][]ResumeOffer{
		"directory":        {{ID: 0, Segments: []SegmentHash{{0, h}}}},
		"unknown id":       {{ID: 9, Segments: []SegmentHash{{0, h}}}},
		"repeated id":      {{ID: 2, Segments: []SegmentHash{{0, h}}}, {ID: 2, Segments: []SegmentHash{{0, h}}}},
		"unaligned":        {{ID: 1, Segments: []SegmentHash{{5, h}}}},
		"past end":         {{ID: 1, Segments: []SegmentHash{{3 * SegmentSize, h}}}},
		"repeated segment": {{ID: 1, Segments: []SegmentHash{{0, h}, {0, h}}}},
		"bad hash":         {{ID: 1, Segments: []SegmentHash{{0, "zz"}}}},
		"incomplete saved": {{ID: 1, Saved: true, Segments: []SegmentHash{{0, h}}}},
	}
	for name, offers := range bad {
		if err := ValidateOffers(m, offers); !errors.Is(err, ErrProtocol) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if err := ValidateSkips(good, []Skip{{ID: 1, Offsets: []int64{2 * SegmentSize}}, {ID: 2, Offsets: []int64{0}}}); err != nil {
		t.Fatal(err)
	}
	badSkips := map[string][]Skip{
		"not offered file":    {{ID: 0, Offsets: []int64{0}}},
		"not offered segment": {{ID: 1, Offsets: []int64{SegmentSize}}},
		"repeated":            {{ID: 1, Offsets: []int64{0, 0}}},
		"repeated file":       {{ID: 1, Offsets: []int64{0}}, {ID: 1, Offsets: []int64{2 * SegmentSize}}},
	}
	for name, skips := range badSkips {
		if err := ValidateSkips(good, skips); !errors.Is(err, ErrProtocol) {
			t.Errorf("%s: %v", name, err)
		}
	}
	saved := []ResumeOffer{{ID: 1, Saved: true, Segments: []SegmentHash{{0, h}, {SegmentSize, h}, {2 * SegmentSize, h}}}}
	if err := ValidateSkips(saved, []Skip{{ID: 1, Offsets: []int64{0}}}); !errors.Is(err, ErrProtocol) {
		t.Errorf("partial skip of a saved file: %v", err)
	}
}

func TestResumePaging(t *testing.T) {
	var offers []ResumeOffer
	for i := range 3000 {
		offers = append(offers, ResumeOffer{ID: i, Segments: []SegmentHash{{0, strings.Repeat("ab", 32)}}})
	}
	pages, err := ResumePages(offers)
	if err != nil || len(pages) < 2 || !pages[len(pages)-1].Last {
		t.Fatalf("pages: %d, %v", len(pages), err)
	}
	n := 0
	for _, p := range pages {
		data, err := Encode(p)
		if err != nil {
			t.Fatal(err)
		}
		got, err := Decode(data)
		if err != nil {
			t.Fatal(err)
		}
		n += len(got.Offers)
	}
	if n != len(offers) {
		t.Fatalf("paged %d offers, want %d", n, len(offers))
	}
	if pages, _ := SkipPages(nil); len(pages) != 1 || !pages[0].Last {
		t.Fatal("an empty skip list must still send one final page")
	}
}

func TestLargeOfferSpansPages(t *testing.T) {
	h := strings.Repeat("cd", 32)
	big := ResumeOffer{ID: 5, Saved: true}
	var offsets []int64
	for i := range 1500 { // a 47 GiB file
		big.Segments = append(big.Segments, SegmentHash{int64(i) * SegmentSize, h})
		offsets = append(offsets, int64(i)*SegmentSize)
	}
	pages, err := ResumePages([]ResumeOffer{big, {ID: 6, Segments: []SegmentHash{{0, h}}}})
	if err != nil || len(pages) < 2 {
		t.Fatalf("pages: %d, %v", len(pages), err)
	}
	var items []ResumeOffer
	for _, p := range pages {
		data, err := Encode(p)
		if err != nil {
			t.Fatal(err)
		}
		got, err := Decode(data)
		if err != nil {
			t.Fatal(err)
		}
		items = append(items, got.Offers...)
	}
	merged, err := MergeOffers(items)
	if err != nil || len(merged) != 2 || len(merged[0].Segments) != 1500 || !merged[0].Saved {
		t.Fatalf("merged: %d offers, %v", len(merged), err)
	}
	if _, err := MergeOffers([]ResumeOffer{{ID: 1, Saved: true}, {ID: 1}}); !errors.Is(err, ErrProtocol) {
		t.Fatalf("inconsistent Saved: %v", err)
	}

	skipPages, err := SkipPages([]Skip{{ID: 5, Offsets: offsets}, {ID: 5, Offsets: nil}})
	if err != nil {
		t.Fatal(err)
	}
	var skips []Skip
	for _, p := range skipPages {
		skips = append(skips, p.Skips...)
	}
	mergedSkips, err := MergeSkips(skips)
	if err != nil || len(mergedSkips) != 1 || len(mergedSkips[0].Offsets) != 1500 {
		t.Fatalf("merged skips: %+v, %v", len(mergedSkips), err)
	}
}
