package transfer

import (
	"bufio"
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
		p := &Partial{
			store: s,
			entry: e,
			name:  name,
			f:     f,
			w:     bufio.NewWriterSize(f, writeBufferSize),
			h:     sha256.New(),
		}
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

// Partial is a file being received into the staging directory.
type Partial struct {
	store *Store
	entry protocol.Entry
	name  string

	mu     sync.Mutex
	f      *os.File
	w      *bufio.Writer
	h      hash.Hash
	n      int64
	closed bool
}

// Written returns the number of bytes accepted so far.
func (p *Partial) Written() int64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.n
}

// Write appends b, which the caller may reuse after Write returns.
func (p *Partial) Write(b []byte) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return fmt.Errorf("%w: file already closed", errWrite)
	}
	p.h.Write(b)
	if _, err := p.w.Write(b); err != nil {
		return fmt.Errorf("%w: %v", errWrite, err)
	}
	p.n += int64(len(b))
	return nil
}

// Commit flushes and syncs the file, checks it against the sender's SHA-256,
// applies permissions and modification time, and publishes it without
// replacing anything. It returns the saved path relative to the output root.
// On error the staged file is removed.
func (p *Partial) Commit(wantSHA256 string) (string, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return "", fmt.Errorf("%w: file already closed", errWrite)
	}
	p.closed = true
	defer p.store.forget(p)

	err := p.w.Flush()
	if err == nil {
		err = p.f.Sync()
	}
	if cerr := p.f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		_ = p.store.root.Remove(p.name)
		return "", fmt.Errorf("%w: %v", errWrite, err)
	}
	if got := hex.EncodeToString(p.h.Sum(nil)); got != wantSHA256 {
		_ = p.store.root.Remove(p.name)
		return "", fmt.Errorf("%w for %q", ErrChecksumMismatch, p.entry.Path)
	}
	root := p.store.root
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

// Abort discards the staged file.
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
