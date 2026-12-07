package transfer

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/afsan7/beam/internal/protocol"
)

// tree describes a directory: relative slash path -> "dir" or the file's
// SHA-256.
func tree(t *testing.T, root string) map[string]string {
	t.Helper()
	got := map[string]string{}
	err := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil || p == root {
			return err
		}
		rel := filepath.ToSlash(must(filepath.Rel(root, p)))
		if d.IsDir() {
			got[rel] = "dir"
			return nil
		}
		data, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		sum := sha256.Sum256(data)
		got[rel] = hex.EncodeToString(sum[:])
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return got
}

func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}

func writeTree(t *testing.T, root string, files map[string][]byte, dirs ...string) {
	t.Helper()
	for _, d := range dirs {
		if err := os.MkdirAll(filepath.Join(root, filepath.FromSlash(d)), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	for rel, data := range files {
		p := filepath.Join(root, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, data, 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

func sameTree(t *testing.T, want, got map[string]string) {
	t.Helper()
	for k, v := range want {
		if got[k] != v {
			t.Errorf("%s: got %q, want %q", k, got[k], v)
		}
	}
	for k := range got {
		if _, ok := want[k]; !ok {
			t.Errorf("unexpected %s", k)
		}
	}
}

func TestFolderRoundTrip(t *testing.T) {
	src, out := t.TempDir(), t.TempDir()
	writeTree(t, src, map[string][]byte{
		"photos/a.jpg":            randomBytes(100_000, 1),
		"photos/2024/b.bin":       randomBytes(3<<20, 2),
		"photos/deep/a/b/c/d.txt": []byte("deep"),
		"photos/名前/ファイル.txt":      []byte("unicode"),
		"photos/run.sh":           []byte("#!/bin/sh\n"),
		"photos/empty.txt":        nil,
		"notes.txt":               []byte("top-level file"),
	}, "photos/empty-folder", "photos/2024/also-empty")
	if err := os.Chmod(filepath.Join(src, "photos/run.sh"), 0o755); err != nil {
		t.Fatal(err)
	}
	plan, err := PlanPaths([]string{filepath.Join(src, "photos"), filepath.Join(src, "notes.txt")})
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.Skipped) != 0 {
		t.Fatalf("skipped: %v", plan.Skipped)
	}
	for i, e := range plan.Manifest.Entries {
		if dir := filepath.ToSlash(filepath.Dir(e.Path)); dir != "." && i > 0 {
			found := false
			for _, prev := range plan.Manifest.Entries[:i] {
				found = found || (prev.Dir && prev.Path == dir)
			}
			if !found {
				t.Fatalf("%s is listed before its folder", e.Path)
			}
		}
	}
	res := runPair(t, plan, out, pairConfig{})
	if res.sendErr != nil || res.recvErr != nil {
		t.Fatalf("sender: %v, receiver: %v", res.sendErr, res.recvErr)
	}
	sameTree(t, tree(t, src), tree(t, out))
	if runtime.GOOS != "windows" {
		info, err := os.Stat(filepath.Join(out, "photos/run.sh"))
		if err != nil || info.Mode().Perm() != 0o755 {
			t.Fatalf("run.sh mode %v, %v", info.Mode(), err)
		}
	}
}

func TestFolderSkipsLinks(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symlinks need privileges on Windows")
	}
	src, out := t.TempDir(), t.TempDir()
	writeTree(t, src, map[string][]byte{"outside.txt": []byte("secret"), "photos/real.txt": []byte("real")})
	if err := os.Symlink("../outside.txt", filepath.Join(src, "photos/link.txt")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("..", filepath.Join(src, "photos/up")); err != nil {
		t.Fatal(err)
	}
	plan, err := PlanPaths([]string{filepath.Join(src, "photos")})
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.Skipped) != 2 || !strings.Contains(strings.Join(plan.Skipped, "\n"), "symbolic link") {
		t.Fatalf("skipped = %v, want the two links", plan.Skipped)
	}
	res := runPair(t, plan, out, pairConfig{})
	if res.sendErr != nil || res.recvErr != nil {
		t.Fatalf("sender: %v, receiver: %v", res.sendErr, res.recvErr)
	}
	sameTree(t, map[string]string{"photos": "dir", "photos/real.txt": digest(t, filepath.Join(src, "photos/real.txt"))}, tree(t, out))
}

func TestFolderNameClash(t *testing.T) {
	src, out := t.TempDir(), t.TempDir()
	writeTree(t, src, map[string][]byte{"photos/new.txt": []byte("new"), "docs/d.txt": []byte("d")})
	writeTree(t, out, map[string][]byte{"photos/old.txt": []byte("old"), "docs": []byte("a file named docs")})
	before := tree(t, out)
	plan, err := PlanPaths([]string{filepath.Join(src, "photos"), filepath.Join(src, "docs")})
	if err != nil {
		t.Fatal(err)
	}
	res := runPair(t, plan, out, pairConfig{})
	if res.sendErr != nil || res.recvErr != nil {
		t.Fatalf("sender: %v, receiver: %v", res.sendErr, res.recvErr)
	}
	got := tree(t, out)
	for k, v := range before {
		if got[k] != v {
			t.Fatalf("existing %s was changed", k)
		}
	}
	if _, merged := got["photos/new.txt"]; merged {
		t.Fatal("incoming folder was merged into the existing one")
	}
	if got["photos-1/new.txt"] == "" || got["docs-1/d.txt"] == "" {
		t.Fatalf("renamed folders missing: %v", got)
	}
}

func TestEmptyFolderOnly(t *testing.T) {
	src, out := t.TempDir(), t.TempDir()
	writeTree(t, src, nil, "nothing/inside")
	plan, err := PlanPaths([]string{filepath.Join(src, "nothing")})
	if err != nil {
		t.Fatal(err)
	}
	if plan.Manifest.Files() != 0 {
		t.Fatal("expected no files")
	}
	res := runPair(t, plan, out, pairConfig{})
	if res.sendErr != nil || res.recvErr != nil {
		t.Fatalf("sender: %v, receiver: %v", res.sendErr, res.recvErr)
	}
	sameTree(t, map[string]string{"nothing": "dir", "nothing/inside": "dir"}, tree(t, out))
}

func TestPlanPathsFolderErrors(t *testing.T) {
	src := t.TempDir()
	writeTree(t, src, map[string][]byte{"x/photos/a": nil, "y/photos/b": nil})
	if _, err := PlanPaths([]string{filepath.Join(src, "x/photos"), filepath.Join(src, "y/photos")}); err == nil {
		t.Fatal("two folders with the same name were accepted")
	}
	if _, err := PlanPaths([]string{string(filepath.Separator)}); err == nil {
		t.Fatal("the filesystem root was accepted")
	}
	writeTree(t, src, map[string][]byte{"case/A.txt": []byte("1"), "case/a.txt": []byte("2")})
	if entries, _ := os.ReadDir(filepath.Join(src, "case")); len(entries) == 2 {
		if _, err := PlanPaths([]string{filepath.Join(src, "case")}); err == nil {
			t.Fatal("names differing only by case were accepted")
		}
	}
}

// TestImplicitParentFolders sends a manifest whose nested file has no folder
// entry, into a directory where that folder's name is already taken.
func TestImplicitParentFolders(t *testing.T) {
	out := t.TempDir()
	writeTree(t, out, map[string][]byte{"x": []byte("existing file")})
	f, result := startFakeSender(t, out, nil)
	payload := []byte("hello")
	f.handshake(protocol.Manifest{Entries: []protocol.Entry{{ID: 0, Path: "x/y/z.txt", Size: 5, Mode: 0o644}}, Total: 5})
	f.expect(protocol.TypeAccept)
	f.send(f.lane, protocol.Message{T: protocol.TypeBegin, ID: 0})
	_ = f.lane.Send(payload)
	f.send(f.lane, protocol.Message{T: protocol.TypeEnd, ID: 0, SHA256: sha(payload)})
	f.expect(protocol.TypeAck)
	f.send(f.control, protocol.Message{T: protocol.TypeDone})
	if err := waitErr(t, result); err != nil {
		t.Fatal(err)
	}
	if data, err := os.ReadFile(filepath.Join(out, "x-1/y/z.txt")); err != nil || string(data) != "hello" {
		t.Fatalf("x-1/y/z.txt = %q, %v", data, err)
	}
	if data, _ := os.ReadFile(filepath.Join(out, "x")); string(data) != "existing file" {
		t.Fatal("existing file x was changed")
	}
}

func TestFolderGivenAsLink(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symlinks need privileges on Windows")
	}
	src, out := t.TempDir(), t.TempDir()
	writeTree(t, src, map[string][]byte{"real/a.txt": []byte("a")})
	link := filepath.Join(src, "pics")
	if err := os.Symlink(filepath.Join(src, "real"), link); err != nil {
		t.Fatal(err)
	}
	plan, err := PlanPaths([]string{link})
	if err != nil {
		t.Fatal(err)
	}
	if plan.Manifest.Files() != 1 || plan.Manifest.Entries[0].Path != "pics" {
		t.Fatalf("plan for a linked folder: %+v skipped=%v", plan.Manifest.Entries, plan.Skipped)
	}
	res := runPair(t, plan, out, pairConfig{})
	if res.sendErr != nil || res.recvErr != nil {
		t.Fatalf("sender: %v, receiver: %v", res.sendErr, res.recvErr)
	}
	if data, _ := os.ReadFile(filepath.Join(out, "pics/a.txt")); string(data) != "a" {
		t.Fatal("pics/a.txt missing")
	}
}

func TestFailedFolderTransferLeavesNoEmptyFolders(t *testing.T) {
	src, out := t.TempDir(), t.TempDir()
	writeTree(t, src, map[string][]byte{"photos/big.bin": randomBytes(64<<20, 4)}, "photos/empty", "photos/a/b")
	plan, err := PlanPaths([]string{filepath.Join(src, "photos")})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	rep := newCountingReporter()
	go func() {
		<-rep.first
		cancel()
	}()
	res := runPair(t, plan, out, pairConfig{senderCtx: ctx, receiverRep: rep, noResume: true})
	if res.sendErr == nil || res.recvErr == nil {
		t.Fatalf("expected both sides to fail: %v / %v", res.sendErr, res.recvErr)
	}
	assertOutput(t, out)
	if entries, _ := os.ReadDir(out); len(entries) != 0 {
		t.Fatalf("left behind: %v", entries)
	}
}

func TestUnreadableSubfolderIsSkipped(t *testing.T) {
	if runtime.GOOS == "windows" || os.Geteuid() == 0 {
		t.Skip("relies on Unix permissions for a non-root user")
	}
	src := t.TempDir()
	writeTree(t, src, map[string][]byte{"photos/ok.txt": []byte("ok"), "photos/locked/x.txt": []byte("x")})
	locked := filepath.Join(src, "photos/locked")
	if err := os.Chmod(locked, 0); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(locked, 0o755) })
	plan, err := PlanPaths([]string{filepath.Join(src, "photos")})
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.Skipped) != 1 || !strings.Contains(plan.Skipped[0], "cannot be read") {
		t.Fatalf("skipped = %v", plan.Skipped)
	}
	for _, e := range plan.Manifest.Entries {
		if strings.HasPrefix(e.Path, "photos/locked") {
			t.Fatalf("unreadable folder still planned: %s", e.Path)
		}
	}
}

func TestUnreadableFileIsSkipped(t *testing.T) {
	if runtime.GOOS == "windows" || os.Geteuid() == 0 {
		t.Skip("relies on Unix permissions for a non-root user")
	}
	src := t.TempDir()
	writeTree(t, src, map[string][]byte{"photos/ok.txt": []byte("ok"), "photos/secret.txt": []byte("x")})
	secret := filepath.Join(src, "photos/secret.txt")
	if err := os.Chmod(secret, 0); err != nil {
		t.Fatal(err)
	}
	plan, err := PlanPaths([]string{filepath.Join(src, "photos")})
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.Skipped) != 1 || plan.Manifest.Files() != 1 {
		t.Fatalf("skipped = %v, files = %d", plan.Skipped, plan.Manifest.Files())
	}
	if _, err := PlanPaths([]string{secret}); err == nil {
		t.Fatal("an unreadable file given directly was accepted")
	}
}

func TestFileReplacedByLinkAfterPlanning(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symlinks need privileges on Windows")
	}
	src, out := t.TempDir(), t.TempDir()
	writeTree(t, src, map[string][]byte{"photos/a.txt": []byte("public"), "secret.txt": []byte("SECRET")})
	plan, err := PlanPaths([]string{filepath.Join(src, "photos")})
	if err != nil {
		t.Fatal(err)
	}
	// Swap in a link to a file with the same size and time.
	a := filepath.Join(src, "photos/a.txt")
	info, _ := os.Stat(a)
	secret := filepath.Join(src, "secret.txt")
	if err := os.Chtimes(secret, info.ModTime(), info.ModTime()); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(a); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(secret, a); err != nil {
		t.Fatal(err)
	}
	res := runPair(t, plan, out, pairConfig{})
	if !errors.Is(res.sendErr, errSourceChanged) {
		t.Fatalf("sender: %v, want errSourceChanged", res.sendErr)
	}
	if _, err := os.Stat(filepath.Join(out, "photos/a.txt")); err == nil {
		t.Fatal("the link's target was sent")
	}
}

func TestPlanPathsRejectsStagingFolderAndSanitizes(t *testing.T) {
	src := t.TempDir()
	writeTree(t, src, nil, ".beam")
	if _, err := PlanPaths([]string{filepath.Join(src, ".beam")}); err == nil {
		t.Fatal("a folder named .beam was accepted")
	}
	if runtime.GOOS == "windows" {
		return
	}
	writeTree(t, src, map[string][]byte{"f/ok.txt": nil, "f/bad\x1b[2J.txt": nil})
	plan, err := PlanPaths([]string{filepath.Join(src, "f")})
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.Skipped) != 1 || strings.ContainsRune(plan.Skipped[0], 0x1b) {
		t.Fatalf("skipped = %q", plan.Skipped)
	}
}

func TestWithSuffixFitsComponent(t *testing.T) {
	long := strings.Repeat("é", protocol.MaxComponentLen/2) + "x" // 255 bytes
	for _, got := range []string{withSuffix(long, "-12"), numbered(long, 7), numbered("d/"+strings.Repeat("a", 251)+".txt", 3)} {
		last := got[strings.LastIndexByte(got, '/')+1:]
		if len(last) > protocol.MaxComponentLen || !utf8.ValidString(got) {
			t.Fatalf("%d bytes, valid=%v: %q", len(last), utf8.ValidString(got), got)
		}
	}
	longExt := "a." + strings.Repeat("e", 253)
	if got := numbered(longExt, 1); len(got) > protocol.MaxComponentLen {
		t.Fatalf("numbered with a long extension is %d bytes", len(got))
	}
	if got := numbered("d/"+strings.Repeat("a", 251)+".txt", 3); !strings.HasSuffix(got, "-3.txt") {
		t.Fatalf("numbered long name = %q", got)
	}
}
