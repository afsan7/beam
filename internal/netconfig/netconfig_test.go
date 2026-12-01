package netconfig

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func envOf(m map[string]string) func(string) string {
	return func(k string) string { return m[k] }
}

func writeConfig(t *testing.T, body string, mode os.FileMode) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(p, []byte(body), mode); err != nil {
		t.Fatal(err)
	}
	return p
}

func ptr(b bool) *bool { return &b }

const fileBody = `{
  "stun": ["stun:file.example:3478"],
  "turn": [{"url": "turn:relay.example:3478", "username": "fileuser", "password": "filepass"}],
  "relay_only": true
}`

func TestLoadPrecedence(t *testing.T) {
	path := writeConfig(t, fileBody, 0o600)
	env := map[string]string{EnvSTUN: "stun:env.example:3478", EnvRelayOnly: "false"}

	// File only.
	l, err := Load(Overrides{ConfigPath: path}, envOf(nil))
	if err != nil {
		t.Fatal(err)
	}
	if !l.FileFound || l.STUN[0] != "stun:file.example:3478" || !l.RelayOnly || l.TURN[0].Username != "fileuser" {
		t.Fatalf("file only: %+v", l)
	}

	// Environment beats the file.
	l, err = Load(Overrides{ConfigPath: path}, envOf(env))
	if err != nil {
		t.Fatal(err)
	}
	if l.STUN[0] != "stun:env.example:3478" || l.RelayOnly {
		t.Fatalf("env over file: %+v", l)
	}

	// Flags beat the environment.
	l, err = Load(Overrides{ConfigPath: path, STUN: []string{"stun:flag.example:3478"}, RelayOnly: ptr(true)}, envOf(env))
	if err != nil {
		t.Fatal(err)
	}
	if l.STUN[0] != "stun:flag.example:3478" || !l.RelayOnly {
		t.Fatalf("flag over env: %+v", l)
	}

	// The config path itself can come from the environment.
	l, err = Load(Overrides{}, envOf(map[string]string{EnvConfig: path}))
	if err != nil || !l.FileFound {
		t.Fatalf("BEAM_CONFIG: %+v, %v", l, err)
	}
}

func TestLoadTURNCredentials(t *testing.T) {
	// Flag URL, username from the flag, password from the environment.
	l, err := Load(Overrides{ConfigPath: filepath.Join(t.TempDir(), "none.json"), TURN: []string{"turn:r.example:3478"}, TURNUser: "alice"},
		envOf(map[string]string{EnvTURNPassword: "pw"}))
	if err == nil {
		t.Fatal("an explicit config path that does not exist was accepted")
	}
	noFile := Overrides{TURN: []string{"turn:r.example:3478"}, TURNUser: "alice"}
	withHome(t)
	l, err = Load(noFile, envOf(map[string]string{EnvTURNPassword: "pw"}))
	if err != nil || l.TURN[0].Username != "alice" || l.TURN[0].Password != "pw" {
		t.Fatalf("flag TURN: %+v, %v", l.TURN, err)
	}

	// No password anywhere.
	_, err = Load(noFile, envOf(nil))
	if err == nil || !strings.Contains(err.Error(), EnvTURNPassword) {
		t.Fatalf("missing password: %v", err)
	}

	// A file entry without a password takes it from the environment.
	path := writeConfig(t, `{"turn":[{"url":"turn:r.example:3478","username":"bob"}]}`, 0o600)
	l, err = Load(Overrides{ConfigPath: path}, envOf(map[string]string{EnvTURNPassword: "envpw"}))
	if err != nil || l.TURN[0].Password != "envpw" || l.TURN[0].Username != "bob" {
		t.Fatalf("file TURN with env password: %+v, %v", l.TURN, err)
	}
}

// withHome points the platform config directory at a temporary one, so the
// user's real config file is never read.
func withHome(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("HOME", dir)
	t.Setenv("XDG_CONFIG_HOME", dir)
	t.Setenv("AppData", dir)
}

func TestLoadDefaultMissingFileIsFine(t *testing.T) {
	withHome(t)
	l, err := Load(Overrides{}, envOf(nil))
	if err != nil || l.FileFound {
		t.Fatalf("default config: %+v, %v", l, err)
	}
	if got := l.ICEServers(); len(got) != 1 || got[0].URLs[0] != DefaultSTUN {
		t.Fatalf("default ICE servers: %+v", got)
	}
}

func TestLoadRejectsBadSettings(t *testing.T) {
	withHome(t)
	cases := map[string]struct {
		o    Overrides
		env  map[string]string
		file string
	}{
		"unknown file field":   {file: `{"stunn": []}`},
		"bad json":             {file: `{`},
		"turn url as stun":     {o: Overrides{STUN: []string{"turn:x.example:3478"}}},
		"not a url":            {o: Overrides{STUN: []string{"stun.example.com"}}},
		"stun url as turn":     {o: Overrides{TURN: []string{"stun:x.example"}, TURNUser: "u"}, env: map[string]string{EnvTURNPassword: "p"}},
		"relay only, no relay": {o: Overrides{RelayOnly: ptr(true)}},
		"bad boolean":          {env: map[string]string{EnvNoSTUN: "maybe"}},
	}
	for name, tc := range cases {
		o := tc.o
		if tc.file != "" {
			o.ConfigPath = writeConfig(t, tc.file, 0o600)
		}
		if _, err := Load(o, envOf(tc.env)); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestPermissionWarning(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Unix permissions")
	}
	open := writeConfig(t, fileBody, 0o644)
	if err := os.Chmod(open, 0o644); err != nil {
		t.Fatal(err)
	}
	l, err := Load(Overrides{ConfigPath: open}, envOf(nil))
	if err != nil || len(l.Warnings) != 1 || !strings.Contains(l.Warnings[0], "chmod 600") {
		t.Fatalf("readable file: %v, %v", l.Warnings, err)
	}
	private := writeConfig(t, fileBody, 0o600)
	if l, _ := Load(Overrides{ConfigPath: private}, envOf(nil)); len(l.Warnings) != 0 {
		t.Fatalf("private file warned: %v", l.Warnings)
	}
}

func TestICEServersAndDescribe(t *testing.T) {
	c := Config{NoSTUN: true, TURN: []TURNServer{{URL: "turn:r.example:3478", Username: "u", Password: "secret"}}}
	servers := c.ICEServers()
	if len(servers) != 1 || servers[0].Username != "u" || servers[0].Credential != "secret" {
		t.Fatalf("ICE servers: %+v", servers)
	}
	desc := strings.Join(Loaded{Config: c, Path: "/x/config.json"}.Describe(), "\n")
	if strings.Contains(desc, "secret") || !strings.Contains(desc, "STUN: off") || !strings.Contains(desc, "turn:r.example:3478") {
		t.Fatalf("Describe:\n%s", desc)
	}
}

func TestLoadPrecedenceEdgeCases(t *testing.T) {
	withHome(t)
	path := writeConfig(t, `{"no_stun": true, "turn":[{"url":"turn:r.example:3478","username":"alice","password":"alicepw"}]}`, 0o600)

	// --stun beats the file's "STUN off".
	l, err := Load(Overrides{ConfigPath: path, STUN: []string{"stun:mine.example:3478"}}, envOf(nil))
	if err != nil || l.NoSTUN || l.STUN[0] != "stun:mine.example:3478" {
		t.Fatalf("--stun over file no_stun: %+v, %v", l.Config, err)
	}

	// A saved relay keeps its own password; the environment does not
	// override credentials written next to a relay.
	l, err = Load(Overrides{ConfigPath: path}, envOf(map[string]string{EnvTURNPassword: "other"}))
	if err != nil || l.TURN[0].Password != "alicepw" {
		t.Fatalf("saved relay credentials: %+v, %v", l.TURN, err)
	}

	// --turn for a saved URL reuses its saved credentials.
	l, err = Load(Overrides{ConfigPath: path, TURN: []string{"turn:r.example:3478"}}, envOf(nil))
	if err != nil || l.TURN[0].Username != "alice" || l.TURN[0].Password != "alicepw" {
		t.Fatalf("--turn reusing saved credentials: %+v, %v", l.TURN, err)
	}

	// --turn-user only applies to relays given with --turn, and a user
	// named there never inherits alice's saved password.
	l, err = Load(Overrides{ConfigPath: path, TURNUser: "bob"}, envOf(nil))
	if err != nil || l.TURN[0].Username != "alice" {
		t.Fatalf("--turn-user without --turn changed a saved relay: %+v, %v", l.TURN, err)
	}
	if _, err := Load(Overrides{ConfigPath: path, TURN: []string{"turn:r.example:3478"}, TURNUser: "bob"}, envOf(nil)); err == nil {
		t.Fatal("bob was given alice's password")
	}

	// Two saved accounts on one relay stay separate.
	two := writeConfig(t, `{"turn":[{"url":"turn:x.example:3478","username":"a","password":"p1"},{"url":"turn:x.example:3478","username":"b","password":"p2"}]}`, 0o600)
	l, err = Load(Overrides{ConfigPath: two}, envOf(map[string]string{EnvTURNPassword: "p1"}))
	if err != nil || l.TURN[0].Password != "p1" || l.TURN[1].Username != "b" || l.TURN[1].Password != "p2" {
		t.Fatalf("two accounts: %+v, %v", l.TURN, err)
	}

	// The environment's pair fills an entry that has no credentials, but
	// never half of one: that could pair one user's password with another.
	bare := writeConfig(t, `{"turn":[{"url":"turn:y.example:3478"}]}`, 0o600)
	l, err = Load(Overrides{ConfigPath: bare}, envOf(map[string]string{EnvTURNUsername: "d", EnvTURNPassword: "dpw"}))
	if err != nil || l.TURN[0].Username != "d" || l.TURN[0].Password != "dpw" {
		t.Fatalf("env pair for a bare entry: %+v, %v", l.TURN, err)
	}
	half := writeConfig(t, `{"turn":[{"url":"turn:y.example:3478","username":"c"}]}`, 0o600)
	if _, err := Load(Overrides{ConfigPath: half}, envOf(map[string]string{EnvTURNUsername: "e", EnvTURNPassword: "e-pw"})); err == nil {
		t.Fatal("user e's password was given to user c")
	}
	twoWaiting := writeConfig(t, `{"turn":[{"url":"turn:a.example:3478","username":"c"},{"url":"turn:b.example:3478","username":"f"}]}`, 0o600)
	if _, err := Load(Overrides{ConfigPath: twoWaiting}, envOf(map[string]string{EnvTURNPassword: "pw"})); err == nil {
		t.Fatal("one password was given to two different users")
	}

	// A --turn relay takes its saved username and the environment's password.
	l, err = Load(Overrides{ConfigPath: half, TURN: []string{"turn:y.example:3478"}}, envOf(map[string]string{EnvTURNPassword: "cpw"}))
	if err != nil || l.TURN[0].Username != "c" || l.TURN[0].Password != "cpw" {
		t.Fatalf("--turn with saved username: %+v, %v", l.TURN, err)
	}

	// An empty config file is no settings, not an error.
	empty := writeConfig(t, "  \n", 0o600)
	if l, err := Load(Overrides{ConfigPath: empty}, envOf(nil)); err != nil || !l.FileFound {
		t.Fatalf("empty file: %v", err)
	}

	// Credentials with no TURN server are reported, not silently dropped.
	l, err = Load(Overrides{TURNUser: "carol"}, envOf(nil))
	if err != nil || len(l.Warnings) != 1 {
		t.Fatalf("orphan credentials: %v, %v", l.Warnings, err)
	}

	// Trailing content and I/O errors are told apart from invalid settings.
	for _, body := range []string{`{"stun":[]} {"relay_only": true}`, `{"stun":[]}}`, `{"stun":[]}]`} {
		trailing := writeConfig(t, body, 0o600)
		if _, err := Load(Overrides{ConfigPath: trailing}, envOf(nil)); !errors.Is(err, ErrInvalid) {
			t.Fatalf("trailing content %q: %v", body, err)
		}
	}
	if _, err := Load(Overrides{ConfigPath: t.TempDir()}, envOf(nil)); err == nil || errors.Is(err, ErrInvalid) {
		t.Fatalf("unreadable config (a directory): %v", err)
	}
}

func TestLoadServer(t *testing.T) {
	path := writeConfig(t, `{"server": "beam.example.com"}`, 0o600)
	l, err := Load(Overrides{ConfigPath: path}, envOf(nil))
	if err != nil || l.Server != "beam.example.com" {
		t.Fatalf("file server: %q, %v", l.Server, err)
	}
	l, _ = Load(Overrides{ConfigPath: path}, envOf(map[string]string{EnvServer: "env.example"}))
	if l.Server != "env.example" {
		t.Fatalf("env server: %q", l.Server)
	}
	l, _ = Load(Overrides{ConfigPath: path, Server: "flag.example"}, envOf(map[string]string{EnvServer: "env.example"}))
	if l.Server != "flag.example" || !strings.Contains(strings.Join(l.Describe(), "\n"), "Pairing server: flag.example") {
		t.Fatalf("flag server: %q", l.Server)
	}
}
