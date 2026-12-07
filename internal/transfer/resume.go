package transfer

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/afsan7/beam/internal/protocol"
)

// Resuming: a receiver whose transfer fails keeps what it already verified
// in a session folder under StagingDir, with a small state file. When the
// same manifest arrives again (same paths, sizes, modes and times), it claims
// that folder, re-hashes what it kept from disk, and offers the hashes; the
// sender hashes its own copies and skips what matches. Nothing is trusted
// without both hashes agreeing.

// KeepFor is how long kept pieces of a failed transfer wait to be resumed.
const KeepFor = 7 * 24 * time.Hour

const stateFile = "state.json"

// resumeState is what a failed receive leaves behind.
type resumeState struct {
	Version int                 `json:"v"`
	Folders map[string]string   `json:"folders,omitempty"`
	Files   map[int]*resumeFile `json:"files"`
}

// resumeFile is one file's progress: saved under Saved, or segments Done in
// its part file.
type resumeFile struct {
	Saved string  `json:"saved,omitempty"`
	Done  []int64 `json:"done,omitempty"`
}

// manifestKey identifies a manifest for resuming.
func manifestKey(m protocol.Manifest) string {
	data, _ := json.Marshal(m.Entries)
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:12])
}

func randomSuffix() string {
	var b [6]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

// Session folders and their locks. A session folder belongs to one
// manifest: .beam/<key>, or .beam/<key>-<random> for a second receiver of the
// same files while the first is still running (that one is never resumed). A
// receiver holds an operating-system lock on the folder's lock file for as
// long as it uses the folder; the kernel releases it only when the process
// exits, so there is no guessing whether its owner is alive. Anything that
// deletes a session folder holds its lock while doing so.
const lockFile = "lock"

// BeginSession sweeps kept data older than KeepFor, then takes the session
// folder for key: it continues its kept state when resume is set, and starts
// it afresh otherwise. If another receiver is using that folder, it uses a
// separate folder of its own and does not resume.
func (s *Store) BeginSession(key string, resume bool) (*resumeState, error) {
	s.sweep()
	session := StagingDir + "/" + key
	f, err := s.lockSession(session, true)
	switch {
	case errors.Is(err, errNoLocking):
		// No locks here: use an unlocked folder of our own, never resumed
		// (release removes it).
		s.lockErr = err
		session = StagingDir + "/" + key + "-" + randomSuffix()
		if err := s.root.MkdirAll(localPath(session), 0o700); err != nil {
			return nil, fmt.Errorf("%w: creating session folder: %v", errWrite, err)
		}
		s.session = session
		return nil, nil
	case err != nil:
		return nil, err
	case f == nil:
		// Another receiver is using it: use a folder of our own, never
		// resumed.
		session = StagingDir + "/" + key + "-" + randomSuffix()
		if f, err = s.lockSession(session, true); err != nil {
			return nil, err
		}
		if f == nil {
			return nil, fmt.Errorf("%w: could not lock a new session folder", errWrite)
		}
		s.session, s.lockF = session, f
		return nil, nil
	}
	s.session, s.lockF, s.primary = session, f, true
	if !resume {
		// Starting over: clear what earlier attempts kept, but not the lock.
		entries, _ := fs.ReadDir(s.root.FS(), session)
		for _, e := range entries {
			if e.Name() != lockFile {
				_ = s.root.RemoveAll(localPath(session + "/" + e.Name()))
			}
		}
		return nil, nil
	}
	st, err := s.loadState()
	if err != nil {
		return nil, nil // nothing usable kept; the folder serves this attempt
	}
	return st, nil
}

// lockSession locks session's lock file, creating the folder first if
// create is set. It returns nil, without error, if another receiver holds
// the lock or the folder is gone.
func (s *Store) lockSession(session string, create bool) (*os.File, error) {
	name := localPath(session + "/" + lockFile)
	for range 3 {
		madeDir, madeFile := false, false
		if create {
			if _, err := s.root.Lstat(localPath(session)); errors.Is(err, fs.ErrNotExist) {
				if err := s.root.MkdirAll(localPath(session), 0o700); err != nil {
					return nil, fmt.Errorf("%w: creating session folder: %v", errWrite, err)
				}
				madeDir = true
			}
		}
		f, err := s.root.OpenFile(name, os.O_RDWR, 0)
		if errors.Is(err, fs.ErrNotExist) && create {
			f, err = s.root.OpenFile(name, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
			madeFile = err == nil
			if errors.Is(err, fs.ErrExist) {
				continue // someone else just made it; open theirs
			}
		}
		if err != nil {
			if create {
				return nil, fmt.Errorf("%w: opening session lock: %v", errWrite, err)
			}
			return nil, nil
		}
		ok, err := tryLock(f)
		if err != nil {
			// Locks are unsupported here. Undo only what this call made:
			// an existing lock file may be another machine's.
			f.Close()
			if madeFile {
				_ = s.root.Remove(name)
			}
			if madeDir {
				_ = s.root.Remove(localPath(session)) // only if empty
			}
			return nil, fmt.Errorf("%w: %v", errNoLocking, err)
		}
		if !ok {
			f.Close()
			return nil, nil
		}
		// The folder may have been deleted between opening and locking;
		// only a lock on the file still at this path counts.
		held, err1 := f.Stat()
		now, err2 := s.root.Stat(name)
		if err1 == nil && err2 == nil && os.SameFile(held, now) {
			return f, nil
		}
		f.Close()
		if !create {
			return nil, nil
		}
	}
	return nil, nil
}

// release deletes the session folder unless keep is set, then releases the
// lock. Deleting first, while the lock is held, means no other receiver can
// start using the folder in between.
func (s *Store) release(keep bool) {
	if s.lockF == nil {
		if !keep {
			_ = s.root.RemoveAll(localPath(s.session)) // unlocked: our own folder
		}
		return
	}
	failed := false
	if !keep {
		failed = s.root.RemoveAll(localPath(s.session)) != nil
	}
	s.lockF.Close()
	s.lockF = nil
	if failed {
		// Some systems cannot delete a file that is still open; only then
		// finish after closing it (a newcomer's fresh lock is not at risk on
		// those systems, since an open lock file cannot be deleted).
		_ = s.root.Remove(localPath(s.session + "/" + lockFile))
		_ = s.root.Remove(localPath(s.session))
	}
}

// errNoLocking means the file system cannot lock session folders.
var errNoLocking = errors.New("file locking is not supported here")

// sweep removes Beam session folders nobody is using whose last activity is
// older than KeepFor. It only deletes inside StagingDir, and only while
// holding the folder's lock.
func (s *Store) sweep() {
	entries, err := fs.ReadDir(s.root.FS(), StagingDir)
	if err != nil {
		return
	}
	// A folder is idle when nothing in it but the lock has changed within
	// KeepFor (taking the lock touches the folder itself, so that is not a
	// sign of use).
	idle := func(dir string) bool {
		entries, err := fs.ReadDir(s.root.FS(), dir)
		if err != nil {
			return false
		}
		for _, e := range entries {
			if e.Name() == lockFile {
				continue
			}
			if info, err := e.Info(); err == nil && time.Since(info.ModTime()) <= KeepFor {
				return false
			}
		}
		return true
	}
	for _, e := range entries {
		if !e.IsDir() || !sessionName.MatchString(e.Name()) {
			continue
		}
		dir := StagingDir + "/" + e.Name()
		if !idle(dir) {
			continue
		}
		f, _ := s.lockSession(dir, true)
		if f == nil {
			continue // in use, or locks unsupported
		}
		// Check again under the lock: its owner may have just saved.
		failed := false
		if idle(dir) {
			failed = s.root.RemoveAll(localPath(dir)) != nil
		}
		f.Close()
		if failed {
			_ = s.root.Remove(localPath(dir + "/" + lockFile))
			_ = s.root.Remove(localPath(dir))
		}
	}
}

func (s *Store) loadState() (*resumeState, error) {
	data, err := s.root.ReadFile(localPath(s.session + "/" + stateFile))
	if err != nil {
		return nil, err
	}
	var st resumeState
	if err := json.Unmarshal(data, &st); err != nil || st.Version != 1 {
		return nil, errors.New("unreadable resume state")
	}
	for id, f := range st.Files {
		if f == nil {
			delete(st.Files, id)
		}
	}
	return &st, nil
}

// SaveState records st in the session folder, replacing any earlier state
// atomically.
func (s *Store) SaveState(st *resumeState) error {
	st.Version = 1
	data, err := json.Marshal(st)
	if err != nil {
		return err
	}
	tmp := localPath(s.session + "/" + stateFile + ".tmp")
	if err := s.root.WriteFile(tmp, data, 0o600); err != nil {
		return err
	}
	return s.root.Rename(tmp, localPath(s.session+"/"+stateFile))
}

// partName is where entry id is staged in this session.
func (s *Store) partName(id int) string {
	return s.session + "/" + strconv.Itoa(id) + ".part"
}

// hashSegments returns the SHA-256 of each listed segment of the file at rel
// (relative to the output root), holding an entry of entrySize bytes. A
// saved file must be exactly that size; a part file must at least cover the
// listed segments. It reports false if the file is missing or too short.
func (s *Store) hashSegments(ctx context.Context, rel string, entrySize int64, offsets []int64, saved bool) ([]protocol.SegmentHash, bool) {
	f, err := s.root.Open(localPath(rel))
	if err != nil {
		return nil, false
	}
	defer f.Close()
	info, err := f.Stat()
	switch {
	case err != nil || !info.Mode().IsRegular():
		return nil, false
	case saved && info.Size() != entrySize:
		return nil, false
	case info.Size() < maxOffsetEnd(entrySize, offsets):
		return nil, false
	}
	size := entrySize
	var out []protocol.SegmentHash
	for _, off := range offsets {
		if ctx.Err() != nil {
			return nil, false
		}
		sum, err := hashRange(f, off, protocol.SegmentLen(size, off))
		if err != nil {
			return nil, false
		}
		out = append(out, protocol.SegmentHash{Offset: off, SHA256: sum})
	}
	return out, true
}

func hashRange(f io.ReaderAt, off, n int64) (string, error) {
	h := sha256.New()
	if _, err := io.Copy(h, io.NewSectionReader(f, off, n)); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// allSegments lists every segment offset of a file of the given size.
func allSegments(size int64) []int64 {
	out := make([]int64, protocol.Segments(size))
	for i := range out {
		out[i] = int64(i) * protocol.SegmentSize
	}
	return out
}

// buildOffers turns kept state into offers, re-reading every kept segment
// from disk. Files whose kept data is gone are left out.
func (r *receiverRun) buildOffers(m protocol.Manifest, st *resumeState) []protocol.ResumeOffer {
	if st == nil {
		return nil
	}
	ids := make([]int, 0, len(st.Files))
	for id := range st.Files {
		ids = append(ids, id)
	}
	sort.Ints(ids)
	var offers []protocol.ResumeOffer
	for _, id := range ids {
		if id < 0 || id >= len(m.Entries) || m.Entries[id].Dir {
			continue
		}
		f, e := st.Files[id], m.Entries[id]
		switch {
		case f.Saved != "":
			// Only ever where this entry is saved: its own folder, any name
			// publishing could have given it, and never inside StagingDir.
			first, _, _ := strings.Cut(f.Saved, "/")
			if protocol.ValidatePath(f.Saved) != nil || strings.EqualFold(first, StagingDir) ||
				path.Dir(f.Saved) != path.Dir(r.dest(e.Path)) {
				continue
			}
			if segs, ok := r.store.hashSegments(r.ctx, f.Saved, e.Size, allSegments(e.Size), true); ok {
				offers = append(offers, protocol.ResumeOffer{ID: id, Saved: true, Segments: segs})
			}
		case len(f.Done) > 0:
			var valid []int64
			seen := map[int64]bool{}
			for _, off := range f.Done {
				if protocol.ValidSegment(e.Size, off) && !seen[off] {
					seen[off] = true
					valid = append(valid, off)
				}
			}
			if len(valid) == 0 {
				continue
			}
			if segs, ok := r.store.hashSegments(r.ctx, r.store.partName(id), e.Size, valid, false); ok {
				offers = append(offers, protocol.ResumeOffer{ID: id, Segments: segs})
			}
		}
	}
	return offers
}

// maxOffsetEnd is how long a part file must be to hold the given segments.
func maxOffsetEnd(size int64, offsets []int64) int64 {
	end := int64(0)
	for _, off := range offsets {
		end = max(end, off+protocol.SegmentLen(size, off))
	}
	return end
}

// computeSkips hashes the sender's own copy of each offered segment and
// returns the segments that match. A saved file is skipped only if every
// segment matches. It sends keepalives while it reads.
func (r *senderRun) computeSkips(offers []protocol.ResumeOffer) ([]protocol.Skip, error) {
	stop := r.heartbeat()
	defer stop()
	var skips []protocol.Skip
	for _, o := range offers {
		e := r.plan.Manifest.Entries[o.ID]
		f, err := openSource(r.plan.Paths[o.ID])
		if err != nil {
			return nil, fmt.Errorf("opening %s: %w", r.plan.Paths[o.ID], err)
		}
		if err := checkUnchanged(f, e); err != nil {
			f.Close()
			return nil, err
		}
		var match []int64
		for _, seg := range o.Segments {
			if r.finished() {
				f.Close()
				return nil, errFinished
			}
			sum, err := hashRange(f, seg.Offset, protocol.SegmentLen(e.Size, seg.Offset))
			if err != nil {
				f.Close()
				return nil, fmt.Errorf("reading %s: %w", r.plan.Paths[o.ID], err)
			}
			if sum == seg.SHA256 {
				match = append(match, seg.Offset)
			}
			r.touch()
		}
		f.Close()
		if o.Saved && len(match) != len(o.Segments) {
			match = nil // a saved file that differs is sent again in full
		}
		if len(match) > 0 {
			skips = append(skips, protocol.Skip{ID: o.ID, Offsets: match})
		}
	}
	return skips, nil
}

// keptBytes is the size of the segments listed in st that are still useful.
func keptBytes(m protocol.Manifest, st *resumeState) int64 {
	var n int64
	for id, f := range st.Files {
		if id < 0 || id >= len(m.Entries) {
			continue
		}
		size := m.Entries[id].Size
		if f.Saved != "" {
			n += size
			continue
		}
		for _, off := range f.Done {
			if protocol.ValidSegment(size, off) {
				n += protocol.SegmentLen(size, off)
			}
		}
	}
	return n
}

// resume collects the sender's skip pages and applies them: a saved file it
// skips whole counts as received, a fully kept part file is committed now,
// and a partly kept one continues with its skipped segments marked done.
func (r *receiverRun) resume(m protocol.Manifest, prior *resumeState, offers []protocol.ResumeOffer) error {
	var skips []protocol.Skip
	limit := maxItems(offers)
	pages, offsets := 0, 0
	for {
		msg, err := r.expect(protocol.TypeSkip)
		if err != nil {
			return err
		}
		pages++
		skips = append(skips, msg.Skips...)
		for _, sk := range msg.Skips {
			offsets += len(sk.Offsets)
		}
		if pages > limit || len(skips) > limit || offsets > limit {
			return fmt.Errorf("%w: too many skips", protocol.ErrProtocol)
		}
		if msg.Last {
			break
		}
	}
	skips, err := protocol.MergeSkips(skips)
	if err != nil {
		return err
	}
	if err := protocol.ValidateSkips(offers, skips); err != nil {
		return err
	}
	skipped := make(map[int][]int64, len(skips))
	for _, s := range skips {
		skipped[s.ID] = s.Offsets
	}
	var resumedBytes int64
	for _, o := range offers {
		offsets := skipped[o.ID]
		if len(offsets) == 0 {
			continue
		}
		e := m.Entries[o.ID]
		if o.Saved {
			resumedBytes += e.Size
			if err := r.saved(e, prior.Files[o.ID].Saved, false); err != nil {
				return err
			}
			continue
		}
		p, err := r.store.Create(e, r.dest(e.Path))
		if err != nil {
			return err
		}
		f := &rxFile{partial: p, started: map[int64]bool{}, done: map[int64]bool{}, total: protocol.Segments(e.Size)}
		for _, off := range offsets {
			f.started[off], f.done[off] = true, true
			resumedBytes += protocol.SegmentLen(e.Size, off)
		}
		f.finished = len(offsets)
		r.stateMu.Lock()
		r.rx[o.ID] = f
		r.stateMu.Unlock()
		r.rep.FileStart(e)
		if f.finished == f.total {
			if err := r.commit(e, f, true); err != nil {
				return err
			}
		}
	}
	r.resumedBytes = resumedBytes
	if resumedBytes > 0 {
		r.rep.Notice(fmt.Sprintf("Resuming: %s was already here", formatBytes(resumedBytes)))
		r.rep.Progress(resumedBytes)
	}
	return nil
}

// keepForResume records what a failed transfer already has, so the same
// transfer can continue later. It reports whether anything was kept.
func (r *receiverRun) keepForResume() bool {
	if r.noResume || r.store.session == "" || !r.store.primary {
		return false // a second receiver's folder is never resumed
	}
	// After a protocol violation, a checksum failure, or a write error, this
	// attempt's own progress is not kept. What earlier attempts kept is: it
	// is re-hashed before any of it is used.
	suspect := errors.Is(r.err, protocol.ErrProtocol) || errors.Is(r.err, ErrChecksumMismatch) || errors.Is(r.err, errWrite)
	var peerErr *PeerError
	if errors.As(r.err, &peerErr) {
		switch reason := peerErr.Reason; {
		case strings.Contains(reason, "source file changed"), // a new manifest next time
			strings.HasPrefix(reason, protocol.ErrProtocol.Error()),
			strings.Contains(reason, "checksum mismatch"):
			suspect = true
		}
	}
	r.stateMu.Lock()
	// Start from what earlier attempts kept, so failing again (even before
	// the sender's skips arrive) loses nothing; then add this attempt's
	// progress. Anything stale is caught by the hashes next time.
	st := &resumeState{Folders: map[string]string{}, Files: map[int]*resumeFile{}}
	if r.prior != nil {
		for top, name := range r.prior.Folders {
			st.Folders[top] = name
		}
		for id, f := range r.prior.Files {
			// Once this attempt has checked what was kept, carry forward only
			// what still exists; before that, carry everything.
			if r.offered != nil && !r.offered[id] {
				continue
			}
			st.Files[id] = &resumeFile{Saved: f.Saved, Done: append([]int64(nil), f.Done...)}
		}
	}
	for top, name := range r.folders {
		st.Folders[top] = name // saved files and their folders stay together
	}
	for id, dest := range r.savedByID {
		st.Files[id] = &resumeFile{Saved: dest} // saved files are complete and verified
	}
	for id, f := range r.rx {
		if suspect || f.committed || len(f.done) == 0 {
			continue
		}
		rf := st.Files[id]
		if rf == nil || rf.Saved != "" {
			rf = &resumeFile{}
			st.Files[id] = rf
		}
		have := map[int64]bool{}
		for _, off := range rf.Done {
			have[off] = true
		}
		for off := range f.done {
			if !have[off] {
				rf.Done = append(rf.Done, off)
			}
		}
		sort.Slice(rf.Done, func(i, j int) bool { return rf.Done[i] < rf.Done[j] })
	}
	m := r.manifest
	r.stateMu.Unlock()

	kept := keptBytes(m, st)
	if len(st.Files) == 0 || r.store.SaveState(st) != nil {
		return false
	}
	what := formatBytes(kept) + " already received"
	if kept == 0 {
		what = "a record of the files already saved"
	}
	r.rep.Notice(fmt.Sprintf("Kept %s. Send the same files again within %d days to resume (receive with --no-resume to start over).", what, int(KeepFor.Hours()/24)))
	return true
}

// priorFolder returns the folder an earlier attempt saved top into, if it
// is still there to continue in.
func (r *receiverRun) priorFolder(prior *resumeState, top string) string {
	if prior == nil {
		return ""
	}
	name := prior.Folders[top]
	if name == "" || strings.Contains(name, "/") || strings.EqualFold(name, StagingDir) || protocol.ValidatePath(name) != nil {
		return ""
	}
	info, err := r.store.root.Lstat(localPath(name))
	if err != nil || !info.IsDir() {
		return ""
	}
	// Adopt it only if it still holds a file the earlier attempt saved there.
	savedHere, present := 0, 0
	for _, f := range prior.Files {
		if strings.HasPrefix(f.Saved, name+"/") {
			savedHere++
			if fi, err := r.store.root.Lstat(localPath(f.Saved)); err == nil && fi.Mode().IsRegular() {
				present++
			}
		}
	}
	if savedHere > 0 && present > 0 {
		return name
	}
	return "" // otherwise reserve afresh: the name may now be someone else's
}

// formatBytes renders n in binary units, such as "1.5 GiB".
func formatBytes(n int64) string {
	const unit = 1024
	if n < unit {
		return fmt.Sprintf("%d B", n)
	}
	div, exp := int64(unit), 0
	for v := n / unit; v >= unit; v /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %ciB", float64(n)/float64(div), "KMGTPE"[exp])
}

// resume answers the receiver's offers: it checks them, hashes the matching
// segments of its own files, sends the skip pages, and records what to skip.
// It returns how many files the receiver already has saved, which need no
// acknowledgment.
func (r *senderRun) resume(offers []protocol.ResumeOffer) (int, error) {
	m := r.plan.Manifest
	offers, err := protocol.MergeOffers(offers)
	if err != nil {
		return 0, err
	}
	if err := protocol.ValidateOffers(m, offers); err != nil {
		return 0, err
	}
	r.rep.Status("Checking what the receiver already has")
	skips, err := r.computeSkips(offers)
	if err != nil {
		return 0, err
	}
	pages, err := protocol.SkipPages(skips)
	if err != nil {
		return 0, err
	}
	for _, p := range pages {
		if err := r.sendControl(p); err != nil {
			return 0, err
		}
	}
	saved := map[int]bool{}
	for _, o := range offers {
		saved[o.ID] = o.Saved
	}
	r.skip = make(map[int]map[int64]bool, len(skips))
	var bytes int64
	done := 0
	for _, s := range skips {
		set := make(map[int64]bool, len(s.Offsets))
		e := m.Entries[s.ID]
		for _, off := range s.Offsets {
			set[off] = true
			bytes += protocol.SegmentLen(e.Size, off)
		}
		r.skip[s.ID] = set
		if saved[s.ID] {
			// Already saved on the other side: nothing to send or confirm.
			r.ackMu.Lock()
			r.acked[s.ID] = true
			r.ackMu.Unlock()
			r.rep.FileDone(e, e.Path)
			done++
		}
	}
	r.resumedBytes = bytes
	if bytes > 0 {
		r.rep.Notice(fmt.Sprintf("Resuming: the receiver already has %s", formatBytes(bytes)))
		r.rep.Progress(bytes)
	}
	return done, nil
}

// sessionName matches the session folders BeginSession creates.
var sessionName = regexp.MustCompile(`^[0-9a-f]{24}(-[0-9a-f]{12})?$`)

// onlySessions reports whether StagingDir holds at least one entry and only
// Beam session folders.
func onlySessions(root *os.Root) bool {
	entries, err := fs.ReadDir(root.FS(), StagingDir)
	if err != nil || len(entries) == 0 {
		return false
	}
	for _, e := range entries {
		if !e.IsDir() || !sessionName.MatchString(e.Name()) {
			return false
		}
	}
	return true
}

// maxOfferItems bounds the resume items a sender accepts: one per file plus
// one per segment, the most ResumePages can produce for this manifest.
func (r *senderRun) maxOfferItems() int {
	n := 0
	for _, e := range r.plan.Manifest.Entries {
		if !e.Dir {
			n += 1 + protocol.Segments(e.Size)
		}
	}
	return n
}

// maxItems bounds the skip items a receiver accepts for its offers.
func maxItems(offers []protocol.ResumeOffer) int {
	n := 0
	for _, o := range offers {
		n += 1 + len(o.Segments)
	}
	return n
}
