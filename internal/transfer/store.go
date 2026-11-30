package transfer

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io/fs"
	"os"
	"path"
	"strings"
	"sync"
	"time"

	"github.com/afsan7/beam/internal/protocol"
)

// StagingDir holds incomplete files inside the output directory, so they are
// never visible under their final names and can be published by a same-volume
// link or rename.
const StagingDir = ".beam"

// ErrChecksumMismatch means received bytes do not match the sender's SHA-256.
var ErrChecksumMismatch = errors.New("checksum mismatch")

// errWrite marks local failures to stage or publish a file.
var errWrite = errors.New("write failed")

// writeBufferSize is how much of a segment is buffered between writes.
const writeBufferSize = 1 << 20

// Store stages and publishes received files. Every filesystem operation goes
// through an os.Root, so no peer-supplied path can escape the output directory,
// including through symbolic links.
type Store struct {
	dir  string
	root *os.Root
	// ownStaging records that this store created StagingDir, so Close only
	// ever removes a directory Beam made.
	ownStaging bool

	mu     sync.Mutex
	open   map[*Partial]struct{}
	closed bool
}

// NewStore returns a store for the output directory dir. Nothing is created
// on disk until Prepare.
func NewStore(dir string) *Store {
	return &Store{dir: dir, open: make(map[*Partial]struct{})}
}

// Prepare creates the output directory (if missing) and the staging
// directory. Call it only after the user has accepted the transfer.
func (s *Store) Prepare() error {
	if err := os.MkdirAll(s.dir, 0o755); err != nil {
		return fmt.Errorf("%w: creating output directory: %v", errWrite, err)
	}
	root, err := os.OpenRoot(s.dir)
	if err != nil {
		return fmt.Errorf("%w: opening output directory: %v", errWrite, err)
	}
	info, err := root.Lstat(StagingDir)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		if err := root.Mkdir(StagingDir, 0o700); err != nil {
			_ = root.Close()
			return fmt.Errorf("%w: creating staging directory: %v", errWrite, err)
		}
		s.ownStaging = true
	case err != nil:
		_ = root.Close()
		return fmt.Errorf("%w: checking staging directory: %v", errWrite, err)
	case !info.IsDir():
		_ = root.Close()
		return fmt.Errorf("%w: %s in the output directory is not a directory", errWrite, StagingDir)
	}
	s.mu.Lock()
	s.root = root
	s.mu.Unlock()
	return nil
}

// Close aborts every unpublished file, removes the staging directory if this
// store created it and it is empty, and releases the root. Create fails once
// Close has started.
func (s *Store) Close() error {
	s.mu.Lock()
	s.closed = true
	open := make([]*Partial, 0, len(s.open))
	for p := range s.open {
		open = append(open, p)
	}
	root := s.root
	s.mu.Unlock()
	for _, p := range open {
		p.Abort()
	}
	if root == nil {
		return nil
	}
	if s.ownStaging {
		_ = root.Remove(StagingDir) // fails harmlessly if not empty
	}
	return root.Close()
}

// Create stages a new file for entry e.
func (s *Store) Create(e protocol.Entry) (*Partial, error) {
	for range 8 {
		var b [8]byte
		_, _ = rand.Read(b[:])
		name := StagingDir + "/" + hex.EncodeToString(b[:]) + ".part"
		s.mu.Lock()
		if s.closed || s.root == nil {
			s.mu.Unlock()
			return nil, fmt.Errorf("%w: store is closed", errWrite)
		}
		f, err := s.root.OpenFile(name, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
		if errors.Is(err, fs.ErrExist) {
			s.mu.Unlock()
			continue
		}
		if err != nil {
			s.mu.Unlock()
			return nil, fmt.Errorf("%w: creating staging file: %v", errWrite, err)
		}
		p := &Partial{store: s, entry: e, name: name, f: f}
		s.open[p] = struct{}{}
		s.mu.Unlock()
		return p, nil
	}
	return nil, fmt.Errorf("%w: could not choose a unique staging file name", errWrite)
}

// Mkdir creates directory entry e (and its parents), merging with any
// existing directory of the same name.
func (s *Store) Mkdir(e protocol.Entry) error {
	if err := s.root.MkdirAll(localPath(e.Path), dirPerm(e.Mode)); err != nil {
		return fmt.Errorf("%w: creating directory: %v", errWrite, err)
	}
	return nil
}

func (s *Store) forget(p *Partial) {
	s.mu.Lock()
	delete(s.open, p)
	s.mu.Unlock()
}

// publish moves the staged file tmp to rel, or to the first free "name-N"
// variant if rel is taken. It never replaces an existing file.
func (s *Store) publish(tmp, rel string) (string, error) {
	if dir := path.Dir(rel); dir != "." {
		if err := s.root.MkdirAll(localPath(dir), 0o755); err != nil {
			return "", fmt.Errorf("%w: creating directory: %v", errWrite, err)
		}
	}
	for i := 0; i < 10000; i++ {
		candidate := numbered(rel, i)
		if strings.EqualFold(candidate, StagingDir) {
			continue // a file named like the staging directory
		}
		local := localPath(candidate)
		err := s.root.Link(tmp, local)
		if err == nil {
			_ = s.root.Remove(tmp)
			return candidate, nil
		}
		if errors.Is(err, fs.ErrExist) {
			continue
		}
		// Hard links are unsupported on some filesystems. Reserve the name
		// exclusively, then rename the staged file over the reservation.
		f, rerr := s.root.OpenFile(local, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
		if errors.Is(rerr, fs.ErrExist) {
			continue
		}
		if rerr != nil {
			return "", fmt.Errorf("%w: publishing file: %v", errWrite, rerr)
		}
		_ = f.Close()
		if err := s.root.Rename(tmp, local); err != nil {
			_ = s.root.Remove(local)
			return "", fmt.Errorf("%w: publishing file: %v", errWrite, err)
		}
		return candidate, nil
	}
	return "", fmt.Errorf("%w: no free name for %q", errWrite, rel)
}

// numbered returns rel for i == 0, otherwise rel with "-i" before the
// extension of its last component: "a/b.txt" -> "a/b-1.txt".
func numbered(rel string, i int) string {
	if i == 0 {
		return rel
	}
	dir, name := path.Split(rel)
	ext := path.Ext(name)
	if ext == name { // dotfile such as ".env"
		ext = ""
	}
	return fmt.Sprintf("%s%s-%d%s", dir, strings.TrimSuffix(name, ext), i, ext)
}

func filePerm(mode uint32) os.FileMode { return os.FileMode(mode)&0o755 | 0o600 }
func dirPerm(mode uint32) os.FileMode  { return os.FileMode(mode)&0o755 | 0o700 }

// Partial is a file being received into the staging directory. Its
// segments may be written concurrently from several lanes.
type Partial struct {
	store *Store
	entry protocol.Entry
	name  string
	f     *os.File

	mu     sync.Mutex
	closed bool
}

// Segment starts writing the segment of length bytes at offset.
func (p *Partial) Segment(offset, length int64) *Segment {
	return &Segment{p: p, off: offset, length: length, h: sha256.New()}
}

// Segment writes one segment of a Partial, buffering and hashing as it goes.
// A Segment is used by one goroutine at a time.
type Segment struct {
	p       *Partial
	off     int64
	length  int64
	n       int64 // bytes accepted
	flushed int64 // bytes written to the file
	buf     []byte
	h       hash.Hash
}

// Written returns the number of bytes accepted so far.
func (s *Segment) Written() int64 { return s.n }

// Write appends b to the segment. The caller may reuse b afterwards.
func (s *Segment) Write(b []byte) error {
	if s.n+int64(len(b)) > s.length {
		return fmt.Errorf("%w: more data than the segment length", protocol.ErrProtocol)
	}
	s.h.Write(b)
	if s.buf == nil {
		s.buf = make([]byte, 0, min(int64(writeBufferSize), s.length))
	}
	s.n += int64(len(b))
	// flush writes at the flushed offset, so the buffer may fill partway
	// through b.
	for len(b) > 0 {
		k := copy(s.buf[len(s.buf):cap(s.buf)], b)
		s.buf = s.buf[:len(s.buf)+k]
		b = b[k:]
		if len(s.buf) == cap(s.buf) {
			if err := s.flush(); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *Segment) flush() error {
	if len(s.buf) == 0 {
		return nil
	}
	if _, err := s.p.f.WriteAt(s.buf, s.off+s.flushed); err != nil {
		return fmt.Errorf("%w: %v", errWrite, err)
	}
	s.flushed += int64(len(s.buf))
	s.buf = s.buf[:0]
	return nil
}

// Finish writes any buffered bytes and checks the segment against the
// sender's SHA-256. The segment must be complete.
func (s *Segment) Finish(wantSHA256 string) error {
	if s.n != s.length {
		return fmt.Errorf("%w: %q segment at %d ended after %d of %d bytes", protocol.ErrProtocol, s.p.entry.Path, s.off, s.n, s.length)
	}
	if err := s.flush(); err != nil {
		return err
	}
	s.buf = nil
	if got := hex.EncodeToString(s.h.Sum(nil)); got != wantSHA256 {
		return fmt.Errorf("%w for %q at offset %d", ErrChecksumMismatch, s.p.entry.Path, s.off)
	}
	return nil
}

// Commit syncs the file, applies permissions and modification time, and
// publishes it without replacing anything. Every segment must have finished.
// It returns the saved path relative to the output root. On error the staged
// file is removed.
func (p *Partial) Commit() (string, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return "", fmt.Errorf("%w: file already closed", errWrite)
	}
	p.closed = true
	defer p.store.forget(p)

	err := syncFile(p.f)
	if cerr := p.f.Close(); err == nil {
		err = cerr
	}
	root := p.store.root
	if err != nil {
		_ = root.Remove(p.name)
		return "", fmt.Errorf("%w: %v", errWrite, err)
	}
	if err := root.Chmod(p.name, filePerm(p.entry.Mode)); err != nil {
		_ = root.Remove(p.name)
		return "", fmt.Errorf("%w: setting permissions: %v", errWrite, err)
	}
	if p.entry.MTime != 0 {
		mtime := time.Unix(0, p.entry.MTime)
		_ = root.Chtimes(p.name, time.Now(), mtime) // best effort
	}
	dest, err := p.store.publish(p.name, p.entry.Path)
	if err != nil {
		_ = root.Remove(p.name)
		return "", err
	}
	return dest, nil
}

// Abort discards the staged file. Writes in progress on other lanes fail.
func (p *Partial) Abort() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return
	}
	p.closed = true
	_ = p.f.Close()
	_ = p.store.root.Remove(p.name)
	p.store.forget(p)
}
