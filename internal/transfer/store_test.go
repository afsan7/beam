package transfer

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"testing"

	"github.com/afsan7/beam/internal/protocol"
)

// TestSegmentOddChunks writes a segment in chunks that do not divide the
// write buffer, so flushes happen partway through a chunk.
func TestSegmentOddChunks(t *testing.T) {
	out := t.TempDir()
	s := NewStore(out)
	if err := s.Prepare(); err != nil {
		t.Fatal(err)
	}
	defer s.Close(false)

	data := randomBytes(3*writeBufferSize+777, 5)
	e := protocol.Entry{Path: "odd.bin", Size: int64(len(data)), Mode: 0o644}
	p, err := s.Create(e, e.Path)
	if err != nil {
		t.Fatal(err)
	}
	seg := p.Segment(0, e.Size)
	for rest := data; len(rest) > 0; {
		n := min(50_000, len(rest))
		if err := seg.Write(rest[:n]); err != nil {
			t.Fatal(err)
		}
		rest = rest[n:]
	}
	sum := sha256.Sum256(data)
	if err := seg.Finish(hex.EncodeToString(sum[:])); err != nil {
		t.Fatal(err)
	}
	dest, err := p.Commit()
	if err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(filepath.Join(out, dest))
	if err != nil || !bytes.Equal(got, data) {
		t.Fatalf("file on disk differs from what was written (%d vs %d bytes, %v)", len(got), len(data), err)
	}
}
