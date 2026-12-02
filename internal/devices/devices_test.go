package devices

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

// secret returns a distinct, recognizable test secret.
func secret(n byte) []byte {
	return bytes.Repeat([]byte{n}, SecretSize)
}

func load(t *testing.T, dir string) *Store {
	t.Helper()
	s, err := Load(dir)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	return s
}

func add(t *testing.T, s *Store, name string, sec []byte) string {
	t.Helper()
	got, err := s.Add(name, sec, false)
	if err != nil {
		t.Fatalf("Add(%q): %v", name, err)
	}
	return got
}

func names(list []Device) []string {
	var out []string
	for _, d := range list {
		out = append(out, d.Name)
	}
	return out
}

func TestLoadMissing(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "beam")
	s := load(t, dir)
	if len(s.List()) != 0 || len(s.Warnings()) != 0 {
		t.Fatalf("want empty store, got %v %v", s.List(), s.Warnings())
	}
	if _, err := os.Stat(dir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("Load created the directory: %v", err)
	}
	if s.Path() != filepath.Join(dir, FileName) {
		t.Fatalf("Path = %q", s.Path())
	}
}

func TestRoundTrip(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "beam")
	s := load(t, dir)
	if got := add(t, s, "laptop", secret(1)); got != "laptop" {
		t.Fatalf("Add returned %q", got)
	}
	add(t, s, "Desktop", secret(2))
	add(t, s, "phone.home-1", secret(3))

	if got := names(s.List()); strings.Join(got, ",") != "Desktop,laptop,phone.home-1" {
		t.Fatalf("List = %v", got)
	}
	d, ok := s.Get("LAPTOP")
	if !ok || d.Name != "laptop" || !bytes.Equal(d.Secret, secret(1)) || d.Added.IsZero() {
		t.Fatalf("Get = %+v, %v", d, ok)
	}
	// Returned devices are copies.
	d.Secret[0] = 99
	s.List()[0].Secret[0] = 99
	if d2, _ := s.Get("laptop"); d2.Secret[0] != 1 {
		t.Fatal("Get exposed the stored secret")
	}
	if d2, _ := s.Get("desktop"); d2.Secret[0] != 2 {
		t.Fatal("List exposed the stored secret")
	}

	// A fresh Load sees the same thing.
	s2 := load(t, dir)
	if a, b := s.List(), s2.List(); fmt.Sprint(a) != fmt.Sprint(b) {
		t.Fatalf("reloaded %v, want %v", b, a)
	}

	if err := s.Rename("desktop", "tower"); err != nil {
		t.Fatal(err)
	}
	if err := s.Remove("Laptop"); err != nil {
		t.Fatal(err)
	}
	for _, st := range []*Store{s, load(t, dir)} {
		if got := names(st.List()); strings.Join(got, ",") != "phone.home-1,tower" {
			t.Fatalf("after rename/remove: %v", got)
		}
		if d, _ := st.Get("tower"); !bytes.Equal(d.Secret, secret(2)) {
			t.Fatal("rename lost the secret")
		}
	}
}

func TestNameCollisions(t *testing.T) {
	s := load(t, t.TempDir())
	add(t, s, "laptop", secret(1))
	if got := add(t, s, "Laptop", secret(2)); got != "Laptop-2" {
		t.Fatalf("got %q, want Laptop-2", got)
	}
	if got := add(t, s, "LAPTOP", secret(3)); got != "LAPTOP-3" {
		t.Fatalf("got %q, want LAPTOP-3", got)
	}
	if _, ok := s.Get("laptop-2"); !ok {
		t.Fatal("Get is not case-insensitive")
	}

	long := strings.Repeat("a", MaxNameLen)
	add(t, s, long, secret(4))
	got := add(t, s, long, secret(5))
	if want := strings.Repeat("a", MaxNameLen-2) + "-2"; got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
	// Truncation does not leave the name ending in punctuation.
	dotted := strings.Repeat("b", MaxNameLen-2) + ".c"
	add(t, s, dotted, secret(6))
	got = add(t, s, dotted, secret(7))
	if want := strings.Repeat("b", MaxNameLen-2) + "-2"; got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
	for i := 3; i <= 12; i++ {
		got = add(t, s, long, secret(byte(10+i)))
		if err := ValidName(got); err != nil {
			t.Fatal(err)
		}
	}
	if want := strings.Repeat("a", MaxNameLen-3) + "-12"; got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
}

func TestAddErrors(t *testing.T) {
	s := load(t, t.TempDir())
	if _, err := s.Add("bad name", secret(1), false); err == nil {
		t.Fatal("Add accepted an invalid name")
	}
	if _, err := s.Add("ok", secret(1)[:16], false); err == nil {
		t.Fatal("Add accepted a short secret")
	}
	add(t, s, "one", secret(1))
	_, err := s.Add("other", secret(1), false)
	if !errors.Is(err, ErrDuplicate) || !strings.Contains(err.Error(), `"one"`) {
		t.Fatalf("duplicate secret: %v", err)
	}
	for i := 2; i <= MaxDevices; i++ {
		add(t, s, fmt.Sprintf("d%d", i), secret(byte(i)))
	}
	if _, err := s.Add("extra", secret(200), false); !errors.Is(err, ErrFull) {
		t.Fatalf("full store: %v", err)
	}
	if len(s.List()) != MaxDevices {
		t.Fatal("failed Add changed the store")
	}
}

func TestRemoveRenameErrors(t *testing.T) {
	s := load(t, t.TempDir())
	if err := s.Remove("nope"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Remove: %v", err)
	}
	if err := s.Rename("nope", "x"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Rename: %v", err)
	}
	add(t, s, "a", secret(1))
	add(t, s, "b", secret(2))
	if err := s.Rename("a", "B"); !errors.Is(err, ErrNameTaken) {
		t.Fatalf("Rename onto another device: %v", err)
	}
	if err := s.Rename("a", "-bad"); err == nil {
		t.Fatal("Rename accepted an invalid name")
	}
	if err := s.Rename("a", "A"); err != nil {
		t.Fatalf("case-only rename: %v", err)
	}
	if err := s.Rename("a", "A"); err != nil {
		t.Fatalf("rename to the same name: %v", err)
	}
	if got := names(load(t, s.dir).List()); strings.Join(got, ",") != "A,b" {
		t.Fatalf("got %v", got)
	}
}

func writeFile(t *testing.T, dir, content string) string {
	t.Helper()
	path := filepath.Join(dir, FileName)
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestLoadMalformed(t *testing.T) {
	// A secret whose base64 is easy to spot if it leaks.
	leak := []byte("TOPSECRET-TOPSECRET-TOPSECRET-XY")
	enc := func(b []byte) string { return base64.StdEncoding.EncodeToString(b) }
	dev := func(name string, sec []byte) string {
		return fmt.Sprintf(`{"name":%q,"secret":%q,"added":"2026-01-01T00:00:00Z"}`, name, enc(sec))
	}
	file := func(devs ...string) string {
		return `{"version":1,"devices":[` + strings.Join(devs, ",") + `]}`
	}
	var many []string
	for i := 0; i <= MaxDevices; i++ {
		many = append(many, dev(fmt.Sprintf("d%d", i), secret(byte(i))))
	}
	cases := map[string]string{
		"bad json":          `{"version":1,"devices":[` + dev("a", leak),
		"syntax":            `{"version":1,"devices":[{"name":"a","secret":"` + enc(leak) + `" x}]}`,
		"empty":             ``,
		"unknown field":     `{"version":1,"devices":[],"extra":true}`,
		"unknown dev field": `{"version":1,"devices":[{"name":"a","secret":"` + enc(leak) + `","note":"x"}]}`,
		"wrong version":     `{"version":2,"devices":[]}`,
		"no version":        `{"devices":[]}`,
		"bad name":          file(dev("-a", leak)),
		"empty name":        file(dev("", leak)),
		"short secret":      file(dev("a", leak[:31])),
		"missing secret":    `{"version":1,"devices":[{"name":"a"}]}`,
		"bad base64":        `{"version":1,"devices":[{"name":"a","secret":"` + string(leak) + `!"}]}`,
		"wrong type":        `{"version":1,"devices":[{"name":"a","secret":12}]}`,
		"duplicate names":   file(dev("a", leak), dev("A", secret(1))),
		"duplicate secrets": file(dev("a", leak), dev("b", leak)),
		"too many":          file(many...),
		"trailing":          file(dev("a", leak)) + `{}`,
	}
	for name, content := range cases {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			path := writeFile(t, dir, content)
			_, err := Load(dir)
			if err == nil {
				t.Fatal("Load accepted the file")
			}
			msg := err.Error()
			if !strings.Contains(msg, path) {
				t.Errorf("error does not name the file: %v", err)
			}
			for _, bad := range []string{string(leak[:9]), enc(leak)[:12]} {
				if strings.Contains(msg, bad) {
					t.Errorf("error leaks the secret: %v", err)
				}
			}
		})
	}
}

func TestLoadValid(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, dir, `{"version":1,"devices":null}`)
	if s := load(t, dir); len(s.List()) != 0 {
		t.Fatal("null devices")
	}
	added := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	data, _ := json.Marshal(fileFormat{Version: 1, Devices: []Device{{Name: "x", Secret: secret(9), Added: added}}})
	writeFile(t, dir, string(data))
	d, ok := load(t, dir).Get("X")
	if !ok || !d.Added.Equal(added) || !bytes.Equal(d.Secret, secret(9)) {
		t.Fatalf("got %+v", d)
	}
}

func TestPermissions(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Unix permissions")
	}
	dir := filepath.Join(t.TempDir(), "a", "beam")
	s := load(t, dir)
	add(t, s, "x", secret(1))
	info, err := os.Stat(dir)
	if err != nil || info.Mode().Perm() != 0o700 {
		t.Fatalf("dir mode %v, %v", info.Mode(), err)
	}
	info, err = os.Stat(s.Path())
	if err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("file mode %v, %v", info.Mode(), err)
	}
	if w := load(t, dir).Warnings(); len(w) != 0 {
		t.Fatalf("unexpected warnings %v", w)
	}

	if err := os.Chmod(s.Path(), 0o644); err != nil {
		t.Fatal(err)
	}
	s2 := load(t, dir)
	w := s2.Warnings()
	if len(w) != 1 || !strings.Contains(w[0], s.Path()) || !strings.Contains(w[0], "chmod 600") {
		t.Fatalf("warnings %v", w)
	}
	if len(s2.List()) != 1 {
		t.Fatal("permissive file did not load")
	}
	// Rewriting the file makes it private again.
	add(t, s2, "y", secret(2))
	if info, _ := os.Stat(s.Path()); info.Mode().Perm() != 0o600 {
		t.Fatalf("rewritten file mode %v", info.Mode())
	}
}

func TestWriteFailureKeepsMemory(t *testing.T) {
	if runtime.GOOS == "windows" || os.Getuid() == 0 {
		t.Skip("needs Unix permissions as a normal user")
	}
	dir := t.TempDir()
	s := load(t, dir)
	add(t, s, "x", secret(1))
	if err := os.Chmod(dir, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.Chmod(dir, 0o700) })
	if _, err := s.Add("y", secret(2), false); err == nil {
		t.Fatal("Add succeeded in a read-only directory")
	}
	if err := s.Remove("x"); err == nil {
		t.Fatal("Remove succeeded in a read-only directory")
	}
	if err := s.Rename("x", "z"); err == nil {
		t.Fatal("Rename succeeded in a read-only directory")
	}
	if got := names(s.List()); strings.Join(got, ",") != "x" {
		t.Fatalf("memory changed after failed writes: %v", got)
	}
}

func TestNoTempFiles(t *testing.T) {
	dir := t.TempDir()
	s := load(t, dir)
	add(t, s, "a", secret(1))
	add(t, s, "b", secret(2))
	if err := s.Rename("a", "c"); err != nil {
		t.Fatal(err)
	}
	if err := s.Remove("b"); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].Name() != FileName {
		t.Fatalf("directory holds %v", entries)
	}
}

func TestConcurrentStores(t *testing.T) {
	dir := t.TempDir()
	a, b := load(t, dir), load(t, dir)
	add(t, a, "one", secret(1))
	add(t, b, "two", secret(2))
	// b re-read the file, so it neither lost a's device nor reused its secret.
	if _, err := b.Add("again", secret(1), false); !errors.Is(err, ErrDuplicate) {
		t.Fatalf("b missed a's device: %v", err)
	}
	if got := add(t, b, "one", secret(3)); got != "one-2" {
		t.Fatalf("b reused a's name: %q", got)
	}
	if got := names(load(t, dir).List()); strings.Join(got, ",") != "one,one-2,two" {
		t.Fatalf("file holds %v", got)
	}
	if err := a.Remove("two"); err != nil {
		t.Fatalf("a missed b's device: %v", err)
	}
	if got := names(a.List()); strings.Join(got, ",") != "one,one-2" {
		t.Fatalf("a holds %v", got)
	}
}

func TestConcurrentAddsOneStore(t *testing.T) {
	s := load(t, t.TempDir())
	errs := make(chan error, 8)
	for i := range 8 {
		go func() {
			_, err := s.Add("dev", secret(byte(i+1)), false)
			errs <- err
		}()
	}
	for range 8 {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	if n := len(load(t, s.dir).List()); n != 8 {
		t.Fatalf("file holds %d devices, want 8", n)
	}
}

func TestValidName(t *testing.T) {
	good := []string{"a", "A", "0", "laptop", "Mac-Book_Pro.2", "a-", "a_", strings.Repeat("x", MaxNameLen)}
	bad := []string{"", ".a", "-a", "_a", "a.", "a b", "a/b", "é", "a\x00", strings.Repeat("x", MaxNameLen+1)}
	for _, n := range good {
		if err := ValidName(n); err != nil {
			t.Errorf("ValidName(%q) = %v", n, err)
		}
	}
	for _, n := range bad {
		if ValidName(n) == nil {
			t.Errorf("ValidName(%q) accepted", n)
		}
	}
}

func TestSuggestName(t *testing.T) {
	cases := []struct{ in, want string }{
		{"MacBook-Pro.local", "MacBook-Pro"},
		{"MacBook-Pro.LOCAL.", "MacBook-Pro"},
		{"router.lan", "router"},
		{"box.home", "box"},
		{"box.example.com", "box.example.com"},
		{"", "device"},
		{"   ", "device"},
		{".local", "device"},
		{"---", "device"},
		{"Afsan's MacBook Pro", "Afsan-s-MacBook-Pro"},
		{"Café Ünïcode", "Caf-n-code"},
		{"日本語", "device"},
		{"電脳-box", "box"},
		{"a\x00b\x1b[31mc\n", "a-b-31mc"},
		{"../../etc/passwd", "etc-passwd"},
		{"a..b__c--d", "a.b_c-d"},
		{"a. b", "a.b"},
		{"\xff\xfeok", "ok"},
		{strings.Repeat("ab", 50), strings.Repeat("ab", 20)},
		{strings.Repeat("a", MaxNameLen-1) + ".b", strings.Repeat("a", MaxNameLen-1)},
		{"x" + strings.Repeat("é", 100), "x"},
	}
	for _, c := range cases {
		got := SuggestName(c.in)
		if got != c.want {
			t.Errorf("SuggestName(%q) = %q, want %q", c.in, got, c.want)
		}
		if err := ValidName(got); err != nil {
			t.Errorf("SuggestName(%q) = %q: %v", c.in, got, err)
		}
	}
	if err := ValidName(DefaultName()); err != nil {
		t.Errorf("DefaultName: %v", err)
	}
}

func TestRoutes(t *testing.T) {
	opener := Device{Secret: secret(1), Opener: true}
	joiner := Device{Secret: secret(1)}
	// Each direction is one route, seen the same way from both ends...
	if a, b := opener.ToDevice(), joiner.FromDevice(); a.Mailbox != b.Mailbox || !bytes.Equal(a.Key, b.Key) {
		t.Fatal("opener→joiner differs between the two ends")
	}
	if a, b := joiner.ToDevice(), opener.FromDevice(); a.Mailbox != b.Mailbox || !bytes.Equal(a.Key, b.Key) {
		t.Fatal("joiner→opener differs between the two ends")
	}
	// ...and the two directions never share one, so a sender cannot meet its
	// own inbox.
	if a, b := opener.ToDevice(), opener.FromDevice(); a.Mailbox == b.Mailbox || bytes.Equal(a.Key, b.Key) {
		t.Fatal("both directions share a route")
	}
	r := opener.ToDevice()
	if len(r.Mailbox) != 32 || len(r.Key) != 32 {
		t.Fatalf("route = %q, %x", r.Mailbox, r.Key)
	}
	other := Device{Secret: secret(2), Opener: true}.ToDevice()
	if other.Mailbox == r.Mailbox || bytes.Equal(other.Key, r.Key) {
		t.Fatal("different secrets share a route")
	}
	if strings.HasPrefix(fmt.Sprintf("%x", r.Key), r.Mailbox) {
		t.Fatal("Mailbox and Key agree")
	}
	if bytes.Contains(r.Key, secret(1)[:8]) || strings.Contains(r.Mailbox, fmt.Sprintf("%x", secret(1)[:8])) {
		t.Fatal("derivation exposes the secret")
	}
	m := LocalMailbox(r.Key, 50000)
	if len(m) != 32 || m != LocalMailbox(r.Key, 50000) || m == LocalMailbox(r.Key, 50001) || m == r.Mailbox {
		t.Fatalf("LocalMailbox = %q", m)
	}
}
