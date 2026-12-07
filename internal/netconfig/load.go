package netconfig

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
)

// Environment variables Load reads.
const (
	EnvConfig       = "BEAM_CONFIG"
	EnvSTUN         = "BEAM_STUN"
	EnvNoSTUN       = "BEAM_NO_STUN"
	EnvTURN         = "BEAM_TURN"
	EnvTURNUsername = "BEAM_TURN_USERNAME"
	EnvTURNPassword = "BEAM_TURN_PASSWORD"
	EnvRelayOnly    = "BEAM_RELAY_ONLY"
	EnvServer       = "BEAM_SERVER"
)

// ErrInvalid marks settings that are wrong (as opposed to a config file that
// cannot be read), so callers can report them as the user's mistake.
var ErrInvalid = errors.New("invalid network settings")

func invalid(err error) error { return fmt.Errorf("%w: %w", ErrInvalid, err) }

// Overrides are settings given on the command line. Zero values mean "not
// given", so lower-precedence sources apply.
type Overrides struct {
	ConfigPath string
	STUN       []string
	NoSTUN     *bool
	TURN       []string
	TURNUser   string
	RelayOnly  *bool
	Server     string
}

// Loaded is the effective configuration and where it came from.
type Loaded struct {
	Config
	// Path is the config file that was consulted, and FileFound whether it
	// existed.
	Path      string
	FileFound bool
	// Warnings are problems worth telling the user about that do not stop
	// Beam, such as a config file with a password that others can read.
	Warnings []string
	// Server is the pairing server address, if any; with none, codes are
	// copied and pasted.
	Server string
}

// fileConfig is the JSON config file format.
type fileConfig struct {
	STUN      []string     `json:"stun"`
	NoSTUN    *bool        `json:"no_stun"`
	TURN      []TURNServer `json:"turn"`
	RelayOnly *bool        `json:"relay_only"`
	Server    string       `json:"server"`
}

// DefaultPath returns the platform's config file location, such as
// ~/Library/Application Support/beam/config.json on macOS.
func DefaultPath() (string, error) {
	dir, err := os.UserConfigDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(dir, "beam", "config.json"), nil
}

// Load combines, for each setting, the first of: the command line (o), the
// environment (getenv), the config file, and the default. TURN usernames
// and passwords missing from the chosen source are taken from the
// environment, so a password never has to appear on a command line.
func Load(o Overrides, getenv func(string) string) (Loaded, error) {
	var l Loaded
	explicit := true
	l.Path = o.ConfigPath
	if l.Path == "" {
		l.Path = getenv(EnvConfig)
	}
	if l.Path == "" {
		explicit = false
		p, err := DefaultPath()
		if err == nil {
			l.Path = p
		}
	}

	var file fileConfig
	if l.Path != "" {
		data, err := os.ReadFile(l.Path)
		switch {
		case err == nil:
			l.FileFound = true
			dec := json.NewDecoder(bytes.NewReader(data))
			dec.DisallowUnknownFields()
			if err := dec.Decode(&file); err != nil && !errors.Is(err, io.EOF) {
				return l, invalid(fmt.Errorf("%s: %w", l.Path, err))
			} // an empty file holds no settings
			if _, err := dec.Token(); !errors.Is(err, io.EOF) {
				return l, invalid(fmt.Errorf("%s: unexpected content after the settings", l.Path))
			}
			if w := permissionWarning(l.Path, file); w != "" {
				l.Warnings = append(l.Warnings, w)
			}
		case errors.Is(err, fs.ErrNotExist) && !explicit:
		default:
			return l, fmt.Errorf("reading config file: %w", err)
		}
	}

	envNoSTUN, err := envBool(getenv, EnvNoSTUN)
	if err != nil {
		return l, invalid(err)
	}
	envRelay, err := envBool(getenv, EnvRelayOnly)
	if err != nil {
		return l, invalid(err)
	}

	// STUN servers and the STUN switch are decided together, level by level,
	// so a lower level's "off" cannot silently cancel servers given higher up.
	levels := []struct {
		stun []string
		off  *bool
	}{{o.STUN, o.NoSTUN}, {splitList(getenv(EnvSTUN)), envNoSTUN}, {file.STUN, file.NoSTUN}}
	for i, lv := range levels {
		if lv.off != nil {
			l.NoSTUN = *lv.off
			if !l.NoSTUN {
				for _, lower := range levels[i:] {
					if l.STUN = lower.stun; len(l.STUN) > 0 {
						break
					}
				}
			}
			break
		}
		if len(lv.stun) > 0 {
			l.STUN = lv.stun
			break
		}
	}
	l.RelayOnly = firstBool(o.RelayOnly, envRelay, file.RelayOnly)
	l.Server = firstString(o.Server, strings.TrimSpace(getenv(EnvServer)), file.Server)

	var fromFile bool
	l.TURN, fromFile = resolveTURN(o, getenv, file.TURN)
	if o.TURNUser != "" && len(o.TURN) == 0 && len(splitList(getenv(EnvTURN))) == 0 && len(file.TURN) > 0 {
		l.Warnings = append(l.Warnings, "--turn-user applies only to relays given with --turn or "+EnvTURN+"; the config file's relays keep their own usernames")
	}
	if len(l.TURN) == 0 && (o.TURNUser != "" || getenv(EnvTURNUsername) != "" || getenv(EnvTURNPassword) != "") {
		l.Warnings = append(l.Warnings, "a TURN username or password was given, but no TURN server is set (--turn, "+EnvTURN+", or the config file)")
	}

	if err := l.Validate(); err != nil {
		if strings.Contains(err.Error(), "username and a password") {
			if fromFile {
				err = fmt.Errorf("%w (write both in the config file, or leave both out and set %s and %s)", err, EnvTURNUsername, EnvTURNPassword)
			} else {
				err = fmt.Errorf("%w (give --turn-user or %s, and %s)", err, EnvTURNUsername, EnvTURNPassword)
			}
		}
		return l, invalid(err)
	}
	return l, nil
}

// resolveTURN pairs each relay with its credentials. A password is only ever
// used with the username it was given with, and fromFile reports whether the
// relays came from the config file.
//   - Relays from --turn or BEAM_TURN use --turn-user (else
//     BEAM_TURN_USERNAME) and BEAM_TURN_PASSWORD. Missing either, they take
//     it from the config file's only entry for that URL, and that entry's
//     password only goes with that entry's username.
//   - Otherwise the config file's relays are used with the credentials
//     written next to them. An entry with neither gets the environment's
//     username and password as a pair. An entry with only a username gets
//     BEAM_TURN_PASSWORD when that is unambiguous: it is the only entry
//     waiting for a password, and BEAM_TURN_USERNAME is unset or names the
//     same user. Anything else stays incomplete and is rejected.
func resolveTURN(o Overrides, getenv func(string) string, saved []TURNServer) (out []TURNServer, fromFile bool) {
	envUser, envPass := getenv(EnvTURNUsername), getenv(EnvTURNPassword)
	if urls := firstList(o.TURN, splitList(getenv(EnvTURN))); len(urls) > 0 {
		for _, u := range urls {
			t := TURNServer{URL: u, Username: firstString(o.TURNUser, envUser), Password: envPass}
			if entry, ok := onlyEntry(saved, u); ok {
				if t.Username == "" {
					t.Username = entry.Username
				}
				if t.Password == "" && t.Username == entry.Username {
					t.Password = entry.Password
				}
			}
			out = append(out, t)
		}
		return out, false
	}
	waiting := 0
	for _, t := range saved {
		if t.Username != "" && t.Password == "" {
			waiting++
		}
	}
	for _, t := range saved {
		switch {
		case t.Username == "" && t.Password == "":
			t.Username, t.Password = envUser, envPass
		case t.Password == "" && waiting == 1 && (envUser == "" || envUser == t.Username):
			t.Password = envPass
		}
		out = append(out, t)
	}
	return out, true
}

// onlyEntry returns the config file's entry for url if there is exactly one.
func onlyEntry(saved []TURNServer, url string) (TURNServer, bool) {
	var found []TURNServer
	for _, t := range saved {
		if t.URL == url {
			found = append(found, t)
		}
	}
	if len(found) != 1 {
		return TURNServer{}, false
	}
	return found[0], true
}

func firstString(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
}

func firstList(lists ...[]string) []string {
	for _, l := range lists {
		if len(l) > 0 {
			return l
		}
	}
	return nil
}

func splitList(s string) []string {
	var out []string
	for part := range strings.SplitSeq(s, ",") {
		if part = strings.TrimSpace(part); part != "" {
			out = append(out, part)
		}
	}
	return out
}

// envBool reads a boolean environment variable; nil means unset.
func envBool(getenv func(string) string, env string) (*bool, error) {
	v := strings.TrimSpace(getenv(env))
	if v == "" {
		return nil, nil
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		return nil, fmt.Errorf("%s=%q is not true or false", env, v)
	}
	return &b, nil
}

func firstBool(values ...*bool) bool {
	for _, v := range values {
		if v != nil {
			return *v
		}
	}
	return false
}

// permissionWarning flags a config file holding a TURN password that other
// users can read.
func permissionWarning(path string, file fileConfig) string {
	if runtime.GOOS == "windows" {
		return ""
	}
	hasSecret := false
	for _, t := range file.TURN {
		hasSecret = hasSecret || t.Password != ""
	}
	info, err := os.Stat(path)
	if !hasSecret || err != nil || info.Mode().Perm()&0o044 == 0 {
		return ""
	}
	return fmt.Sprintf("%s holds a TURN password and other users can read it; run: chmod 600 %q", path, path)
}

// Describe summarizes the effective settings for display, without passwords.
func (l Loaded) Describe() []string {
	file := l.Path + " (not found)"
	switch {
	case l.Path == "":
		file = "none (no config directory on this system)"
	case l.FileFound:
		file = l.Path
	}
	lines := []string{"Config file: " + file}
	switch {
	case l.NoSTUN:
		lines = append(lines, "STUN: off")
	case len(l.STUN) == 0:
		lines = append(lines, "STUN: "+DefaultSTUN+" (default)")
	default:
		lines = append(lines, "STUN: "+strings.Join(l.STUN, ", "))
	}
	if len(l.TURN) == 0 {
		lines = append(lines, "TURN: none")
	}
	for _, t := range l.TURN {
		lines = append(lines, fmt.Sprintf("TURN: %s (user %s, password set)", t.URL, t.Username))
	}
	if l.RelayOnly {
		lines = append(lines, "Relay only: yes")
	}
	if l.Server == "" {
		lines = append(lines, "Pairing server: none (codes work on the same network)")
	} else {
		lines = append(lines, "Pairing server: "+l.Server)
	}
	return lines
}
