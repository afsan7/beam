package transfer

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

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

// TestPublishNeverReplaces publishes over names that are taken in various
// ways, by no-replace rename and by the link fallback.
func TestPublishNeverReplaces(t *testing.T) {
	for _, fallback := range []bool{false, true} {
		t.Run(map[bool]string{false: "rename", true: "link"}[fallback], func(t *testing.T) {
			out := t.TempDir()
			s := NewStore(out)
			if err := s.Prepare(); err != nil {
				t.Fatal(err)
			}
			defer s.Close(false)
			s.noRenameExcl.Store(fallback)

			if err := os.WriteFile(filepath.Join(out, "taken.txt"), []byte("mine"), 0o644); err != nil {
				t.Fatal(err)
			}
			target := filepath.Join(t.TempDir(), "target")
			if err := os.WriteFile(target, []byte("outside"), 0o644); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(target, filepath.Join(out, "link.txt")); err != nil {
				t.Skipf("cannot make a symbolic link here: %v", err)
			}
			upper := filepath.Join(out, "CASE.txt")
			if err := os.WriteFile(upper, []byte("upper"), 0o644); err != nil {
				t.Fatal(err)
			}
			_, err := os.Stat(filepath.Join(out, "case.txt"))
			foldsCase := err == nil

			for _, tc := range []struct{ path, want string }{
				{"new.txt", "new.txt"},
				{"taken.txt", "taken-1.txt"},
				{"link.txt", "link-1.txt"},
				{"sub/dir/file.txt", "sub/dir/file.txt"},
				{"sub/dir/file.txt", "sub/dir/file-1.txt"},
				{"case.txt", map[bool]string{false: "case.txt", true: "case-1.txt"}[foldsCase]},
			} {
				data := []byte("incoming " + tc.path)
				dest := commitFile(t, s, tc.path, data)
				if dest != tc.want {
					t.Errorf("%s published as %q, want %q", tc.path, dest, tc.want)
				}
				if got, err := os.ReadFile(filepath.Join(out, dest)); err != nil || !bytes.Equal(got, data) {
					t.Errorf("%s: published file reads %q, %v", dest, got, err)
				}
			}
			for file, want := range map[string]string{"taken.txt": "mine", target: "outside", upper: "upper"} {
				if !filepath.IsAbs(file) {
					file = filepath.Join(out, file)
				}
				if got, _ := os.ReadFile(file); string(got) != want {
					t.Errorf("%s was replaced: %q", file, got)
				}
			}
			if info, err := os.Lstat(filepath.Join(out, "link.txt")); err != nil || info.Mode()&os.ModeSymlink == 0 {
				t.Error("the existing link was replaced")
			}
			if haveRenameExcl && !fallback && s.noRenameExcl.Load() {
				t.Error("no-replace renames were refused, so only the fallback was tested")
			}
			if left, _ := os.ReadDir(filepath.Join(out, StagingDir)); len(left) != 0 {
				t.Errorf("staging files left behind: %v", left)
			}
		})
	}
}

func commitFile(t *testing.T, s *Store, rel string, data []byte) string {
	t.Helper()
	e := protocol.Entry{Path: rel, Size: int64(len(data)), Mode: 0o644}
	p, err := s.Create(e, rel)
	if err != nil {
		t.Fatal(err)
	}
	seg := p.Segment(0, e.Size)
	if err := seg.Write(data); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(data)
	if err := seg.Finish(hex.EncodeToString(sum[:])); err != nil {
		t.Fatal(err)
	}
	dest, err := p.Commit()
	if err != nil {
		t.Fatal(err)
	}
	return dest
}

// TestCommitWhileClosing runs Close while a finished file is being
// committed (as when a lane is still committing at shutdown): the file is
// published, not lost, and nothing new can be staged.
func TestCommitWhileClosing(t *testing.T) {
	out := t.TempDir()
	s := NewStore(out)
	if err := s.Prepare(); err != nil {
		t.Fatal(err)
	}
	closed := make(chan error, 1)
	s.beforePublish = func() {
		go func() { closed <- s.Close(false) }()
		// Close marks the store closed, then waits for this commit.
		for {
			s.mu.Lock()
			c := s.closed
			s.mu.Unlock()
			if c {
				break
			}
			time.Sleep(time.Millisecond)
		}
		if _, err := s.Create(protocol.Entry{Path: "new.txt", ID: 1}, "new.txt"); err == nil {
			t.Error("Create succeeded after Close started")
		}
	}
	data := []byte("complete before shutdown")
	dest := commitFile(t, s, "late.txt", data)
	if err := <-closed; err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(filepath.Join(out, dest)); err != nil || !bytes.Equal(got, data) {
		t.Fatalf("published file reads %q, %v", got, err)
	}
	if _, err := os.Stat(filepath.Join(out, StagingDir)); !os.IsNotExist(err) {
		t.Errorf("staging folder left behind: %v", err)
	}
}

// TestSyncFolders checks that new folders and published files mark their
// folder and every folder above it for syncing.
func TestSyncFolders(t *testing.T) {
	parent := t.TempDir()
	out := filepath.Join(parent, "new", "out")
	s := NewStore(out)
	if err := s.Prepare(); err != nil {
		t.Fatal(err)
	}
	defer s.Close(false)
	if want := []string{filepath.Join(parent, "new"), parent}; !slices.Equal(s.outside, want) {
		t.Errorf("folders to sync outside the output = %v, want %v", s.outside, want)
	}
	if ok, err := s.ReserveDir("album", 0o755); !ok || err != nil {
		t.Fatal(ok, err)
	}
	if err := s.Mkdir("album/empty/deeper", 0o755); err != nil {
		t.Fatal(err)
	}
	commitFile(t, s, "album/sub/x.txt", []byte("x"))
	want := []string{".", "album", "album/empty", "album/sub"}
	s.mu.Lock()
	var got []string
	for d := range s.changed {
		got = append(got, d)
	}
	s.mu.Unlock()
	slices.Sort(got)
	if !slices.Equal(got, want) {
		t.Errorf("folders to sync = %v, want %v", got, want)
	}
	// A folder moved away before the end does not matter.
	if err := os.RemoveAll(filepath.Join(out, "album", "empty")); err != nil {
		t.Fatal(err)
	}
	s.SyncFolders()
	if len(s.changed) != 0 || len(s.outside) != 0 {
		t.Error("SyncFolders left folders marked")
	}
}
