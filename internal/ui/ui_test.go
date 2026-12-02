package ui

import (
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/afsan7/beam/internal/protocol"
	"github.com/afsan7/beam/internal/transfer"
)

func TestItems(t *testing.T) {
	m := protocol.Manifest{Entries: []protocol.Entry{
		{ID: 0, Path: "photos", Dir: true},
		{ID: 1, Path: "photos/a.jpg", Size: 10},
		{ID: 2, Path: "photos/2024", Dir: true},
		{ID: 3, Path: "photos/2024/b.jpg", Size: 5},
		{ID: 4, Path: "notes.txt", Size: 3},
		{ID: 5, Path: "implicit/x", Size: 1},
		{ID: 6, Path: "empty", Dir: true},
	}}
	got := fmt.Sprint(Items(m))
	want := "[{photos true 2 15} {notes.txt false 0 3} {implicit true 1 1} {empty true 0 0}]"
	if got != want {
		t.Fatalf("Items = %s, want %s", got, want)
	}
}

func TestFormatBytes(t *testing.T) {
	for n, want := range map[int64]string{0: "0 B", 1023: "1023 B", 1024: "1.0 KiB", 1536: "1.5 KiB", 5 << 30: "5.0 GiB"} {
		if got := FormatBytes(n); got != want {
			t.Errorf("FormatBytes(%d) = %q, want %q", n, got, want)
		}
	}
}

func TestLargeTransferStillReportsRenames(t *testing.T) {
	var buf strings.Builder
	r := New(Plain, io.Discard, &buf, false)
	m := protocol.Manifest{}
	for i := range 25 {
		m.Entries = append(m.Entries, protocol.Entry{ID: i, Path: fmt.Sprintf("album/f%02d", i), Size: 1})
	}
	m.Total = 25
	r.Start(m)
	r.FileDone(protocol.Entry{Path: "album/f00"}, "album-1/f00") // explained by the folder rename
	r.FileDone(protocol.Entry{Path: "album/f01"}, "album/f01-1") // a file renamed inside
	r.FileDone(protocol.Entry{Path: "album/f02"}, "album/f02")
	out := buf.String()
	if strings.Contains(out, "f00") || strings.Contains(out, "f02") || !strings.Contains(out, "album/f01 saved as album/f01-1") {
		t.Fatalf("output:\n%s", out)
	}
}

func TestFinishRateIgnoresResumedBytes(t *testing.T) {
	var buf strings.Builder
	r := New(Plain, io.Discard, &buf, false)
	r.Finish(transfer.Result{Files: 1, Bytes: 4 << 20, Resumed: 3 << 20, Duration: time.Second}, nil)
	out := buf.String()
	if !strings.Contains(out, "3.0 MiB of it from an earlier attempt") || !strings.Contains(out, "(1.0 MiB/s)") {
		t.Fatalf("summary: %q", out)
	}
}
