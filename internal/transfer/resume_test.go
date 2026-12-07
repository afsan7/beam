package transfer

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/afsan7/beam/internal/netconfig"
	"github.com/afsan7/beam/internal/protocol"
	"github.com/afsan7/beam/internal/signaling/memory"
)

// thresholdReporter cancels the sender once the receiver has written at
// least limit bytes.
type thresholdReporter struct {
	countingReporter
	limit  int64
	cancel context.CancelFunc
	once   sync.Once
}

func (r *thresholdReporter) Progress(n int64) {
	r.countingReporter.Progress(n)
	if r.bytes.Load() >= r.limit {
		r.once.Do(r.cancel)
	}
}

// resumeSource writes a folder with one large file of several segments and
// some small files.
func resumeSource(t *testing.T) (src string, plan Plan) {
	t.Helper()
	src = t.TempDir()
	files := map[string][]byte{"album/z-big.bin": randomBytes(3*protocol.SegmentSize+1234, 11)}
	for i := range 6 {
		files["album/small-"+string(rune('a'+i))+".txt"] = randomBytes(10_000+i, uint64(20+i))
	}
	writeTree(t, src, files)
	plan, err := PlanPaths([]string{filepath.Join(src, "album")})
	if err != nil {
		t.Fatal(err)
	}
	return src, plan
}

// interrupt runs a transfer that the sender abandons after the receiver has
// about limit bytes, and checks that progress was kept.
func interrupt(t *testing.T, plan Plan, out string, limit int64) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	rep := &thresholdReporter{countingReporter: *newCountingReporter(), limit: limit, cancel: cancel}
	res := runPair(t, plan, out, pairConfig{senderCtx: ctx, receiverRep: rep, lanes: 1})
	if res.sendErr == nil || res.recvErr == nil {
		t.Fatalf("the first attempt did not fail: %v / %v", res.sendErr, res.recvErr)
	}
	states, _ := filepath.Glob(filepath.Join(out, StagingDir, "*", stateFile))
	if len(states) != 1 {
		t.Fatalf("expected kept resume state, found %v", states)
	}
}

// resumeOnce runs the transfer again and returns the bytes the sender sent.
func resumeOnce(t *testing.T, plan Plan, out string, noResume bool) int64 {
	t.Helper()
	a, b := memory.Pair()
	snd := NewSender(plan, SenderOptions{Options: Options{NewPeer: netconfig.Loopback(), Signaler: a}, Lanes: 2})
	rcv := NewReceiver(ReceiverOptions{Options: Options{NewPeer: netconfig.Loopback(), Signaler: b}, Dir: out, Confirm: acceptAll, NoResume: noResume})
	errs := make(chan error, 2)
	var recv Result
	go func() { _, err := snd.Run(context.Background()); errs <- err }()
	go func() {
		var err error
		recv, err = rcv.Run(context.Background())
		errs <- err
	}()
	for range 2 {
		select {
		case err := <-errs:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(testTimeout):
			t.Fatal("timed out")
		}
	}
	if recv.Files != plan.Manifest.Files() {
		t.Fatalf("receiver reports %d files, want %d", recv.Files, plan.Manifest.Files())
	}
	return snd.sentBytes.Load()
}

func assertResumed(t *testing.T, src, out string) {
	t.Helper()
	sameTree(t, tree(t, src), tree(t, out))
	if _, err := os.Stat(filepath.Join(out, StagingDir)); err == nil {
		t.Fatal("staging directory left behind after a completed resume")
	}
}

func TestResumeAfterInterruption(t *testing.T) {
	src, plan := resumeSource(t)
	out := t.TempDir()
	interrupt(t, plan, out, 40<<20)
	sent := resumeOnce(t, plan, out, false)
	if sent > plan.Manifest.Total-protocol.SegmentSize {
		t.Fatalf("resumed transfer sent %d of %d bytes; nothing was skipped", sent, plan.Manifest.Total)
	}
	assertResumed(t, src, out) // also proves album/ was reused, not album-1/
}

func TestResumeResendsChangedSource(t *testing.T) {
	src, plan := resumeSource(t)
	out := t.TempDir()
	interrupt(t, plan, out, 40<<20)

	// Change the first segment but keep size and time, so the manifest (and
	// so the resume key) is the same: only the hashes can tell.
	big := filepath.Join(src, "album/z-big.bin")
	info, _ := os.Stat(big)
	f, err := os.OpenFile(big, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt([]byte("changed"), 100); err != nil {
		t.Fatal(err)
	}
	f.Close()
	if err := os.Chtimes(big, info.ModTime(), info.ModTime()); err != nil {
		t.Fatal(err)
	}
	plan2, err := PlanPaths([]string{filepath.Join(src, "album")})
	if err != nil {
		t.Fatal(err)
	}
	resumeOnce(t, plan2, out, false)
	assertResumed(t, src, out)
}

func TestResumeResendsCorruptedPart(t *testing.T) {
	src, plan := resumeSource(t)
	out := t.TempDir()
	interrupt(t, plan, out, 40<<20)
	parts, _ := filepath.Glob(filepath.Join(out, StagingDir, "*", "*.part"))
	if len(parts) == 0 {
		t.Fatal("no kept part file")
	}
	for _, p := range parts {
		f, err := os.OpenFile(p, os.O_WRONLY, 0)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = f.WriteAt([]byte("bitrot"), 10)
		f.Close()
	}
	resumeOnce(t, plan, out, false)
	assertResumed(t, src, out)
}

func TestResumeNeverOverwritesEditedFile(t *testing.T) {
	src, plan := resumeSource(t)
	out := t.TempDir()
	interrupt(t, plan, out, 40<<20)
	// Edit a file the first attempt already saved.
	var edited string
	for _, name := range []string{"small-a.txt", "small-b.txt", "small-c.txt", "small-d.txt", "small-e.txt", "small-f.txt"} {
		p := filepath.Join(out, "album", name)
		if _, err := os.Stat(p); err == nil {
			edited = name
			if err := os.WriteFile(p, []byte("my edits"), 0o644); err != nil {
				t.Fatal(err)
			}
			break
		}
	}
	if edited == "" {
		t.Skip("the first attempt saved no small file before stopping")
	}
	resumeOnce(t, plan, out, false)
	if data, _ := os.ReadFile(filepath.Join(out, "album", edited)); string(data) != "my edits" {
		t.Fatal("an edited file was overwritten")
	}
	base := strings.TrimSuffix(edited, ".txt")
	if digest(t, filepath.Join(out, "album", base+"-1.txt")) != digest(t, filepath.Join(src, "album", edited)) {
		t.Fatal("the sender's version was not saved alongside the edited file")
	}
}

func TestNoResumeStartsOver(t *testing.T) {
	src, plan := resumeSource(t)
	out := t.TempDir()
	interrupt(t, plan, out, 40<<20)
	// Remove what was saved so the fresh transfer lands in the same names.
	_ = os.RemoveAll(filepath.Join(out, "album"))
	sent := resumeOnce(t, plan, out, true)
	if sent != plan.Manifest.Total {
		t.Fatalf("--no-resume sent %d of %d bytes", sent, plan.Manifest.Total)
	}
	assertResumed(t, src, out)
}

func TestStaleKeptDataIsSwept(t *testing.T) {
	out := t.TempDir()
	stale := filepath.Join(out, StagingDir, "0123456789abcdef01234567-aaaaaaaaaaaa")
	writeTree(t, stale, map[string][]byte{stateFile: []byte(`{"v":1,"files":{}}`), "0.part": []byte("old")})
	old := time.Now().Add(-KeepFor - time.Hour)
	for _, p := range []string{filepath.Join(stale, stateFile), filepath.Join(stale, "0.part"), stale} {
		if err := os.Chtimes(p, old, old); err != nil {
			t.Fatal(err)
		}
	}
	src := t.TempDir()
	plan, err := PlanPaths(writeFiles(t, src, map[string][]byte{"a": []byte("x")}))
	if err != nil {
		t.Fatal(err)
	}
	res := runPair(t, plan, out, pairConfig{})
	if res.sendErr != nil || res.recvErr != nil {
		t.Fatal(res.sendErr, res.recvErr)
	}
	if _, err := os.Stat(stale); err == nil {
		t.Fatal("kept data older than KeepFor was not removed")
	}
	assertOutput(t, out, "a")
}

func TestSweepLeavesOtherFoldersAlone(t *testing.T) {
	out := t.TempDir()
	cache := filepath.Join(out, StagingDir, "cache")
	writeTree(t, cache, map[string][]byte{"keep.txt": []byte("not Beam's")})
	old := time.Now().Add(-KeepFor - time.Hour)
	_ = os.Chtimes(cache, old, old)
	src := t.TempDir()
	plan, err := PlanPaths(writeFiles(t, src, map[string][]byte{"a": []byte("x")}))
	if err != nil {
		t.Fatal(err)
	}
	if res := runPair(t, plan, out, pairConfig{}); res.sendErr != nil || res.recvErr != nil {
		t.Fatal(res.sendErr, res.recvErr)
	}
	if data, err := os.ReadFile(filepath.Join(cache, "keep.txt")); err != nil || string(data) != "not Beam's" {
		t.Fatalf("a folder Beam did not make was touched: %v", err)
	}
}

func TestResumeDoesNotAdoptAReplacedFolder(t *testing.T) {
	src, plan := resumeSource(t)
	out := t.TempDir()
	interrupt(t, plan, out, 40<<20)
	// Replace the folder with one of the user's own.
	if err := os.RemoveAll(filepath.Join(out, "album")); err != nil {
		t.Fatal(err)
	}
	writeTree(t, out, map[string][]byte{"album/mine.txt": []byte("the user's")})
	resumeOnce(t, plan, out, false)
	got := tree(t, out)
	if data, _ := os.ReadFile(filepath.Join(out, "album/mine.txt")); string(data) != "the user's" {
		t.Fatal("the user's file was touched")
	}
	for k := range got {
		if strings.HasPrefix(k, "album/") && k != "album/mine.txt" {
			t.Fatalf("incoming file %s was merged into the user's folder", k)
		}
	}
	want := tree(t, filepath.Join(src))
	for k, v := range want {
		k2 := strings.Replace(k, "album", "album-1", 1)
		if got[k2] != v {
			t.Fatalf("%s: got %q, want %q", k2, got[k2], v)
		}
	}
}

func TestMalformedStateIsHandled(t *testing.T) {
	src, plan := resumeSource(t)
	out := t.TempDir()
	interrupt(t, plan, out, 40<<20)
	states, _ := filepath.Glob(filepath.Join(out, StagingDir, "*", stateFile))
	session := filepath.Dir(states[0])
	// A null entry, and a "saved" path pointing into the staging folder.
	bad := `{"v":1,"folders":{"album":"album"},"files":{"1":null,"2":{"saved":".beam/x/2.part"},"3":{"saved":"elsewhere/small-b.txt"}}}`
	if err := os.WriteFile(filepath.Join(session, stateFile), []byte(bad), 0o600); err != nil {
		t.Fatal(err)
	}
	_ = os.RemoveAll(filepath.Join(out, "album"))
	resumeOnce(t, plan, out, false)
	assertResumed(t, src, out)
}

// TestFailedResumeKeepsEarlierProgress fails a resume before the sender's
// skips arrive (the sender stops while checking), and checks that the kept
// progress survives for the next attempt.
func TestFailedResumeKeepsEarlierProgress(t *testing.T) {
	src, plan := resumeSource(t)
	out := t.TempDir()
	interrupt(t, plan, out, 40<<20)

	// A sender that leaves as soon as it is asked to resume.
	ctx, cancel := context.WithCancel(context.Background())
	rep := &statusCanceler{countingReporter: *newCountingReporter(), cancel: cancel, on: "Checking what the receiver already has"}
	res := runPair(t, plan, out, pairConfig{senderCtx: ctx, senderRep: rep})
	cancel()
	if res.sendErr == nil || res.recvErr == nil {
		t.Fatalf("the interrupted resume did not fail: %v / %v", res.sendErr, res.recvErr)
	}
	if states, _ := filepath.Glob(filepath.Join(out, StagingDir, "*", stateFile)); len(states) != 1 {
		t.Fatalf("kept progress was lost: %v", states)
	}
	sent := resumeOnce(t, plan, out, false)
	if sent > plan.Manifest.Total-protocol.SegmentSize {
		t.Fatalf("the third attempt sent %d of %d bytes; earlier progress was lost", sent, plan.Manifest.Total)
	}
	assertResumed(t, src, out)
}

// statusCanceler cancels when a status message containing on is reported.
type statusCanceler struct {
	countingReporter
	cancel context.CancelFunc
	on     string
}

func (r *statusCanceler) Status(msg string) {
	if strings.Contains(msg, r.on) {
		r.cancel()
	}
}

func sessionDir(t *testing.T, out string) string {
	t.Helper()
	states, _ := filepath.Glob(filepath.Join(out, StagingDir, "*", stateFile))
	if len(states) != 1 {
		t.Fatalf("expected one kept session, found %v", states)
	}
	return filepath.Dir(states[0])
}

// TestResumeAfterReceiverCrash leaves a lock file behind, as a killed
// receiver would (its lock was released when it exited), and checks that the
// next attempt takes over and still resumes.
func TestResumeAfterReceiverCrash(t *testing.T) {
	src, plan := resumeSource(t)
	out := t.TempDir()
	interrupt(t, plan, out, 40<<20)
	if err := os.WriteFile(filepath.Join(sessionDir(t, out), lockFile), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	sent := resumeOnce(t, plan, out, false)
	if sent > plan.Manifest.Total-protocol.SegmentSize {
		t.Fatalf("sent %d of %d bytes: the crashed attempt's progress was not reused", sent, plan.Manifest.Total)
	}
	assertResumed(t, src, out)
}

// TestBusySessionIsLeftAlone holds the session's lock, as a running receiver
// of the same files would, and checks that another receiver neither uses nor
// disturbs that session.
func TestBusySessionIsLeftAlone(t *testing.T) {
	_, plan := resumeSource(t)
	out := t.TempDir()
	interrupt(t, plan, out, 40<<20)
	session := sessionDir(t, out)
	f, err := os.OpenFile(filepath.Join(session, lockFile), os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if ok, err := tryLock(f); !ok || err != nil {
		t.Skipf("no file locking here: %v", err)
	}
	before := tree(t, session)
	_ = os.RemoveAll(filepath.Join(out, "album"))
	sent := resumeOnce(t, plan, out, false)
	if sent != plan.Manifest.Total {
		t.Fatalf("sent %d of %d bytes: a busy session was used", sent, plan.Manifest.Total)
	}
	if after := tree(t, session); len(after) != len(before) {
		t.Fatalf("the busy session changed: %v -> %v", before, after)
	}
	if extra, _ := filepath.Glob(filepath.Join(out, StagingDir, "*-*")); len(extra) != 0 {
		t.Fatalf("the second receiver's folder was kept: %v", extra)
	}
}

// TestResumeAfterOnlyEmptyFilesSaved fails a folder transfer after it saved
// only empty files, and checks that the retry continues in the same folder.
func TestResumeAfterOnlyEmptyFilesSaved(t *testing.T) {
	src := t.TempDir()
	writeTree(t, src, map[string][]byte{
		"proj/a-init.py":  nil,
		"proj/b-init.py":  nil,
		"proj/z-data.bin": randomBytes(protocol.SegmentSize+100, 3),
	})
	plan, err := PlanPaths([]string{filepath.Join(src, "proj")})
	if err != nil {
		t.Fatal(err)
	}
	out := t.TempDir()
	interrupt(t, plan, out, 4<<20) // before the first segment of the data file completes
	resumeOnce(t, plan, out, false)
	if _, err := os.Stat(filepath.Join(out, "proj-1")); err == nil {
		t.Fatal("the retry saved into a second folder")
	}
	assertResumed(t, src, out)
}
