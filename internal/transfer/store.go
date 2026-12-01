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
	"path/filepath"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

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
	// session is this transfer's folder inside StagingDir (see BeginSession),
	// locked through lockF. primary is false for a second receiver's
	// separate folder, which is never resumed.
	session string
	lockF   *os.File
	primary bool
	// lockErr is set when session folders cannot be locked here, which
	// turns resuming off.
	lockErr error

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
	default:
		// An existing one is Beam's if it holds only Beam session folders
		// (left by an attempt to resume); then it may be removed once empty.
		s.ownStaging = onlySessions(root)
	}
	s.mu.Lock()
	s.root = root
	s.mu.Unlock()
	return nil
}

// Close releases the store. With keep, unpublished files and the session
// folder stay on disk for a later attempt to resume; otherwise they are
// removed, along with the staging directory if this store created it and it
// is empty. Create fails once Close has started.
func (s *Store) Close(keep bool) error {
	s.mu.Lock()
	s.closed = true
	open := make([]*Partial, 0, len(s.open))
	for p := range s.open {
		open = append(open, p)
	}
	root := s.root
	s.mu.Unlock()
	for _, p := range open {
		if keep {
			p.detach()
		} else {
			p.Abort()
		}
	}
	if root == nil {
		return nil
	}
	if s.session != "" {
		s.release(keep)
	}
	if s.ownStaging {
		_ = root.Remove(StagingDir) // fails harmlessly if not empty
	}
	return root.Close()
}

// Create stages entry e, to be published at dest (a slash-separated path
// relative to the output directory). In a session (see BeginSession) the part
// file is named after the entry, and one kept from a failed attempt is
// continued: the session folder belongs to this transfer alone.
func (s *Store) Create(e protocol.Entry, dest string) (*Partial, error) {
	if s.session != "" {
		name := s.partName(e.ID)
		flags := os.O_RDWR | os.O_CREATE
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.closed || s.root == nil {
			return nil, fmt.Errorf("%w: store is closed", errWrite)
		}
		f, err := s.root.OpenFile(localPath(name), flags, 0o600)
		if err != nil {
			return nil, fmt.Errorf("%w: creating staging file: %v", errWrite, err)
		}
		p := &Partial{store: s, entry: e, dest: dest, name: localPath(name), f: f}
		s.open[p] = struct{}{}
		return p, nil
	}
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
		p := &Partial{store: s, entry: e, dest: dest, name: name, f: f}
		s.open[p] = struct{}{}
		s.mu.Unlock()
		return p, nil
	}
	return nil, fmt.Errorf("%w: could not choose a unique staging file name", errWrite)
}

// Mkdir creates the directory dir (and its parents) inside a folder that
// ReserveDir created, so it never merges into anything that existed before.
func (s *Store) Mkdir(dir string, mode uint32) error {
	if err := s.root.MkdirAll(localPath(dir), dirPerm(mode)); err != nil {
		return fmt.Errorf("%w: creating folder: %v", errWrite, err)
	}
	return nil
}

// ReserveDir creates the top-level folder name for an incoming folder. It
// reports false, without error, if anything by that name already exists; the
// caller then tries another name. Creating it is atomic, so two transfers
// can never share a folder.
func (s *Store) ReserveDir(name string, mode uint32) (bool, error) {
	err := s.root.Mkdir(localPath(name), dirPerm(mode))
	switch {
	case err == nil:
		return true, nil
	case errors.Is(err, fs.ErrExist):
		return false, nil
	}
	return false, fmt.Errorf("%w: creating folder: %v", errWrite, err)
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
	if ext == name || len(ext) > protocol.MaxComponentLen/2 {
		ext = "" // a dotfile such as ".env", or an extension too long to keep
	}
	return dir + withSuffix(strings.TrimSuffix(name, ext), fmt.Sprintf("-%d%s", i, ext))
}

// withSuffix returns name+suffix, shortening name at a character boundary so
// the result fits in one path component.
func withSuffix(name, suffix string) string {
	for len(name) > 0 && len(name)+len(suffix) > protocol.MaxComponentLen {
		_, size := utf8.DecodeLastRuneInString(name)
		name = name[:len(name)-size]
	}
	return name + suffix
}

// RemoveEmptyFolders removes every empty folder in the trees under the given
// top-level folders, deepest first, leaving any folder that holds a file.
func (s *Store) RemoveEmptyFolders(tops []string) {
	s.mu.Lock()
	root := s.root
	s.mu.Unlock()
	if root == nil {
		return
	}
	for _, top := range tops {
		var dirs []string
		_ = fs.WalkDir(root.FS(), filepath.ToSlash(localPath(top)), func(p string, d fs.DirEntry, err error) error {
			if err == nil && d.IsDir() {
				dirs = append(dirs, p)
			}
			return nil
		})
		for i := len(dirs) - 1; i >= 0; i-- {
			_ = root.Remove(filepath.FromSlash(dirs[i])) // fails if not empty
		}
	}
}

func filePerm(mode uint32) os.FileMode { return os.FileMode(mode)&0o755 | 0o600 }
func dirPerm(mode uint32) os.FileMode  { return os.FileMode(mode)&0o755 | 0o700 }

// Partial is a file being received into the staging directory. Its
// segments may be written concurrently from several lanes.
type Partial struct {
	store *Store
	entry protocol.Entry
	dest  string // where to publish, relative to the output root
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
	dest, err := p.store.publish(p.name, p.dest)
	if err != nil {
		_ = root.Remove(p.name)
		return "", err
	}
	return dest, nil
}

// detach closes the staged file but leaves it on disk, to be resumed.
func (p *Partial) detach() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return
	}
	p.closed = true
	_ = p.f.Close()
	p.store.forget(p)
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
