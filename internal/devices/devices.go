// Package devices stores saved devices: other computers this one has paired
// with once, each kept under a name with a shared secret, so later transfers
// can find and authenticate them without a code. The store is a small JSON
// file in the Beam config directory; this package also derives the values
// other packages use from a device's secret.
package devices

import (
	"bytes"
	"crypto/hkdf"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"time"
)

// FileName is the store's file name inside the Beam config directory.
const FileName = "devices.json"

// SecretSize is the length of a device's shared secret in bytes.
const SecretSize = 32

// MaxDevices is the most devices a store holds. Keep it in step with the LAN
// announcer's key limit.
const MaxDevices = 32

// MaxNameLen is the longest device name, in bytes.
const MaxNameLen = 40

// fileVersion is the only store format version this package reads and writes.
const fileVersion = 1

// Errors returned by Store methods; test for them with errors.Is.
var (
	ErrNotFound  = errors.New("no saved device with that name")
	ErrFull      = errors.New("too many saved devices")
	ErrDuplicate = errors.New("this device is already saved")
	ErrNameTaken = errors.New("another saved device already has that name")
)

// Device is one saved device.
type Device struct {
	Name   string    `json:"name"`
	Secret []byte    `json:"secret"` // SecretSize bytes (base64 in JSON)
	Added  time.Time `json:"added"`
	// Opener is whether this computer opened the code when the two paired
	// (the other one joined it). It gives each direction of the pair its
	// own meeting place; see Route.
	Opener bool `json:"opener"`
}

// Route is where one direction of a pair meets: the transfers one side
// sends to the other. The two directions never share a route, so a sender
// cannot meet its own inbox, nor two inboxes each other.
type Route struct {
	// Mailbox is the pairing server mailbox id. It reveals nothing about
	// the secret.
	Mailbox string
	// Key is the 32-byte key for local-network announcements.
	Key []byte
}

// ToDevice is the route for transfers this computer sends to d.
func (d Device) ToDevice() Route { return route(d.Secret, d.Opener) }

// FromDevice is the route for transfers d sends to this computer.
func (d Device) FromDevice() Route { return route(d.Secret, !d.Opener) }

// route derives the route for transfers sent by the side that opened the
// pairing code (fromOpener) or by the side that joined it.
func route(secret []byte, fromOpener bool) Route {
	dir := "from joiner"
	if fromOpener {
		dir = "from opener"
	}
	return Route{
		Mailbox: hex.EncodeToString(derive(secret, "beam device mailbox v1 "+dir, 16)),
		Key:     derive(secret, "beam device lan v1 "+dir, 32),
	}
}

// LocalMailbox is the mailbox id for a route's key on a local-network
// pairing server listening on port. It changes with the port, so the id
// someone sees on the network in one session is no use in the next, and
// links nothing across sessions.
func LocalMailbox(key []byte, port int) string {
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte("beam local mailbox v1"))
	mac.Write(binary.BigEndian.AppendUint16(nil, uint16(port)))
	return hex.EncodeToString(mac.Sum(nil)[:16])
}

func (d Device) clone() Device {
	d.Secret = bytes.Clone(d.Secret)
	return d
}

// fileFormat is the JSON layout of devices.json.
type fileFormat struct {
	Version int      `json:"version"`
	Devices []Device `json:"devices"`
}

// Store is the set of saved devices in one config directory. Its methods are
// safe for concurrent use.
//
// Each change re-reads the file just before writing it, so devices another
// Beam process saved in the meantime are kept. The re-read and the write are
// not locked against other processes: two processes changing the store at
// the very same moment can still lose one change. Writes themselves are
// atomic (a temporary file renamed over the old one), so the file is never
// left half-written.
type Store struct {
	mu       sync.Mutex
	dir      string
	path     string
	devices  []Device
	warnings []string
}

// Load reads <dir>/devices.json. A missing file is an empty store; Load
// never creates the directory or the file. A file that is malformed (unknown
// fields, another version, an invalid name, a secret of the wrong length,
// duplicate names or secrets, or more than MaxDevices devices) is an error
// naming the file. On Unix, a file other users can read still loads, with a
// warning in Warnings.
func Load(dir string) (*Store, error) {
	s := &Store{dir: dir, path: filepath.Join(dir, FileName)}
	list, found, err := readFile(s.path)
	if err != nil {
		return nil, err
	}
	s.devices = list
	if found {
		if w := permissionWarning(s.path); w != "" {
			s.warnings = append(s.warnings, w)
		}
	}
	return s, nil
}

// Path returns the location of the store's file.
func (s *Store) Path() string { return s.path }

// Warnings returns problems found while loading that did not stop Beam, such
// as a file other users can read.
func (s *Store) Warnings() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.warnings)
}

// List returns copies of the saved devices, sorted by name ignoring case.
func (s *Store) List() []Device {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Device, len(s.devices))
	for i, d := range s.devices {
		out[i] = d.clone()
	}
	sortDevices(out)
	return out
}

// Get returns a copy of the device with the given name, ignoring case.
func (s *Store) Get(name string) (Device, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if i := indexOf(s.devices, name); i >= 0 {
		return s.devices[i].clone(), true
	}
	return Device{}, false
}

// Add saves a new device with the given secret under name, which must be
// valid (see ValidName; SuggestName makes one); opener is whether this
// computer opened the pairing code. If another device already has the name
// (ignoring case), Add uses name-2, name-3, and so on, and it returns the
// name it used. It fails with ErrDuplicate if the secret is already saved
// and with ErrFull if MaxDevices are saved.
func (s *Store) Add(name string, secret []byte, opener bool) (string, error) {
	if err := ValidName(name); err != nil {
		return "", err
	}
	if len(secret) != SecretSize {
		return "", fmt.Errorf("device secret is %d bytes, want %d", len(secret), SecretSize)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	list, err := s.reload()
	if err != nil {
		return "", err
	}
	for _, d := range list {
		if subtle.ConstantTimeCompare(d.Secret, secret) == 1 {
			return "", fmt.Errorf("%w as %q", ErrDuplicate, d.Name)
		}
	}
	if len(list) >= MaxDevices {
		return "", fmt.Errorf("%w (at most %d); remove one first", ErrFull, MaxDevices)
	}
	name = freeName(name, list)
	list = append(list, Device{
		Name:   name,
		Secret: bytes.Clone(secret),
		Added:  time.Now().UTC().Truncate(time.Second),
		Opener: opener,
	})
	if err := s.save(list); err != nil {
		return "", err
	}
	return name, nil
}

// Remove deletes the device with the given name, ignoring case. It fails with
// ErrNotFound if there is none.
func (s *Store) Remove(name string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	list, err := s.reload()
	if err != nil {
		return err
	}
	i := indexOf(list, name)
	if i < 0 {
		return fmt.Errorf("%w: %q", ErrNotFound, name)
	}
	return s.save(slices.Delete(list, i, i+1))
}

// Rename gives the device named old (ignoring case) the name new, which must
// be valid and must not belong to another device (ErrNameTaken). Changing
// only the case of a device's name is allowed. It fails with ErrNotFound if
// there is no device named old.
func (s *Store) Rename(old, new string) error {
	if err := ValidName(new); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	list, err := s.reload()
	if err != nil {
		return err
	}
	i := indexOf(list, old)
	if i < 0 {
		return fmt.Errorf("%w: %q", ErrNotFound, old)
	}
	if j := indexOf(list, new); j >= 0 && j != i {
		return fmt.Errorf("%w: %q", ErrNameTaken, list[j].Name)
	}
	if list[i].Name == new {
		s.devices = list
		return nil
	}
	list[i].Name = new
	return s.save(list)
}

// reload re-reads the file so changes made by another process since Load are
// not overwritten. It returns a fresh list and leaves s.devices alone.
func (s *Store) reload() ([]Device, error) {
	list, _, err := readFile(s.path)
	return list, err
}

// save writes list and, only once that succeeds, makes it the store's
// contents.
func (s *Store) save(list []Device) error {
	sortDevices(list)
	if list == nil {
		list = []Device{}
	}
	data, err := json.MarshalIndent(fileFormat{Version: fileVersion, Devices: list}, "", "  ")
	if err != nil {
		return fmt.Errorf("saving devices: %w", err)
	}
	data = append(data, '\n')
	if err := writeAtomic(s.dir, s.path, data); err != nil {
		return fmt.Errorf("saving devices: %w", err)
	}
	s.devices = list
	return nil
}

// writeAtomic replaces path with data: a temporary file in dir is written,
// synced, and renamed over path. dir is created (0700) if needed and the file
// is private to the user (0600).
func writeAtomic(dir, path string, data []byte) (err error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, "."+FileName+".tmp-*")
	if err != nil {
		return err
	}
	tmp := f.Name()
	defer func() {
		if err != nil {
			_ = f.Close()
			_ = os.Remove(tmp)
		}
	}()
	if err = f.Chmod(0o600); err != nil {
		return err
	}
	if _, err = f.Write(data); err != nil {
		return err
	}
	if err = f.Sync(); err != nil {
		return err
	}
	if err = f.Close(); err != nil {
		return err
	}
	if err = os.Rename(tmp, path); err != nil {
		return err
	}
	syncDir(dir)
	return nil
}

// syncDir makes a rename in dir durable where the platform allows it; failure
// is not an error, since the new file is already complete.
func syncDir(dir string) {
	if runtime.GOOS == "windows" {
		return
	}
	if d, err := os.Open(dir); err == nil {
		_ = d.Sync()
		_ = d.Close()
	}
}

// readFile reads and validates the store at path. A missing file is an empty
// store with found false.
func readFile(path string) (list []Device, found bool, err error) {
	data, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("reading saved devices: %w", err)
	}
	list, err = parse(data)
	if err != nil {
		return nil, true, fmt.Errorf("%s: %w", path, err)
	}
	return list, true, nil
}

// parse decodes and validates a store file. Its errors never include a
// secret.
func parse(data []byte) ([]Device, error) {
	var file fileFormat
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&file); err != nil {
		return nil, decodeError(err)
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return nil, errors.New("unexpected content after the devices")
	}
	if file.Version != fileVersion {
		return nil, fmt.Errorf("unsupported version %d (this Beam reads version %d)", file.Version, fileVersion)
	}
	if len(file.Devices) > MaxDevices {
		return nil, fmt.Errorf("%d devices saved, at most %d allowed", len(file.Devices), MaxDevices)
	}
	for i, d := range file.Devices {
		if err := ValidName(d.Name); err != nil {
			return nil, fmt.Errorf("device %d: %w", i+1, err)
		}
		if len(d.Secret) != SecretSize {
			return nil, fmt.Errorf("device %q: secret is %d bytes, want %d", d.Name, len(d.Secret), SecretSize)
		}
		for _, e := range file.Devices[:i] {
			if strings.EqualFold(e.Name, d.Name) {
				return nil, fmt.Errorf("two devices are named %q", d.Name)
			}
			if subtle.ConstantTimeCompare(e.Secret, d.Secret) == 1 {
				return nil, fmt.Errorf("devices %q and %q have the same secret", e.Name, d.Name)
			}
		}
	}
	return file.Devices, nil
}

// decodeError describes a JSON decoding error without quoting the file's
// contents, which may hold secrets.
func decodeError(err error) error {
	var syntax *json.SyntaxError
	var typ *json.UnmarshalTypeError
	var b64 base64.CorruptInputError
	switch {
	case errors.Is(err, io.EOF):
		return errors.New("file is empty")
	case errors.Is(err, io.ErrUnexpectedEOF):
		return errors.New("file ends too early")
	case errors.As(err, &syntax):
		return fmt.Errorf("invalid JSON at byte %d", syntax.Offset)
	case errors.As(err, &typ):
		if typ.Field != "" {
			return fmt.Errorf("field %q is not valid", typ.Field)
		}
		return errors.New("wrong JSON layout")
	case errors.As(err, &b64):
		return errors.New("a secret is not valid base64")
	case strings.Contains(err.Error(), "unknown field"):
		return err // names the field, not its value
	default:
		return errors.New("invalid JSON")
	}
}

// permissionWarning flags a store that other users can read.
func permissionWarning(path string) string {
	if runtime.GOOS == "windows" {
		return ""
	}
	info, err := os.Stat(path)
	if err != nil || info.Mode().Perm()&0o044 == 0 {
		return ""
	}
	return fmt.Sprintf("%s holds device secrets and other users can read it; run: chmod 600 %q", path, path)
}

func indexOf(list []Device, name string) int {
	for i, d := range list {
		if strings.EqualFold(d.Name, name) {
			return i
		}
	}
	return -1
}

func sortDevices(list []Device) {
	slices.SortStableFunc(list, func(a, b Device) int {
		return strings.Compare(strings.ToLower(a.Name), strings.ToLower(b.Name))
	})
}

// freeName returns name, or name-2, name-3, ... (shortened to fit
// MaxNameLen) if the name is taken in list.
func freeName(name string, list []Device) string {
	if indexOf(list, name) < 0 {
		return name
	}
	for n := 2; ; n++ {
		suffix := fmt.Sprintf("-%d", n)
		base := name
		if len(base)+len(suffix) > MaxNameLen {
			// name starts with a letter or digit, so something is left.
			base = strings.TrimRight(base[:MaxNameLen-len(suffix)], ".-_")
		}
		if c := base + suffix; indexOf(list, c) < 0 {
			return c
		}
	}
}

// ValidName reports whether name can name a device: 1 to MaxNameLen bytes of
// ASCII letters, digits, '.', '_' and '-', starting with a letter or digit
// and not ending in '.'.
func ValidName(name string) error {
	switch {
	case name == "":
		return errors.New("device name is empty")
	case len(name) > MaxNameLen:
		return fmt.Errorf("device name %q is longer than %d characters", name, MaxNameLen)
	case !isAlnum(name[0]):
		return fmt.Errorf("device name %q must start with a letter or digit", name)
	case name[len(name)-1] == '.':
		return fmt.Errorf("device name %q must not end with '.'", name)
	}
	for i := 0; i < len(name); i++ {
		if c := name[i]; !isAlnum(c) && !isPunct(c) {
			return fmt.Errorf("device name %q may hold only letters, digits, '.', '_' and '-'", name)
		}
	}
	return nil
}

func isAlnum(c byte) bool {
	return 'a' <= c && c <= 'z' || 'A' <= c && c <= 'Z' || '0' <= c && c <= '9'
}

func isPunct(c byte) bool { return c == '.' || c == '_' || c == '-' }

// SuggestName turns any string, such as a host name or a name proposed by
// another device (untrusted), into a valid device name: a trailing ".local",
// ".lan" or ".home" is dropped, other characters are mapped to '-', runs of
// punctuation are collapsed, the ends are trimmed, and the result is cut to
// MaxNameLen. It returns "device" if nothing is left.
func SuggestName(s string) string {
	s = strings.TrimRight(strings.TrimSpace(s), ".")
	lower := strings.ToLower(s)
	for _, suffix := range []string{".local", ".lan", ".home"} {
		if strings.HasSuffix(lower, suffix) {
			s = s[:len(s)-len(suffix)]
			break
		}
	}
	var b strings.Builder
	for _, r := range s {
		if b.Len() > MaxNameLen {
			break
		}
		c := byte('-')
		if r < 0x80 && (isAlnum(byte(r)) || isPunct(byte(r))) {
			c = byte(r)
		}
		if isPunct(c) {
			out := b.String()
			if out == "" || isPunct(out[len(out)-1]) {
				continue // trim leading punctuation, collapse runs
			}
		}
		b.WriteByte(c)
	}
	name := b.String()
	if len(name) > MaxNameLen {
		name = name[:MaxNameLen]
	}
	name = strings.TrimRight(name, ".-_")
	if name == "" {
		return "device"
	}
	return name
}

// DefaultName suggests a name for this computer from its host name, or
// "device" if the host name is unknown.
func DefaultName() string {
	host, err := os.Hostname()
	if err != nil {
		return "device"
	}
	return SuggestName(host)
}

func derive(secret []byte, info string, n int) []byte {
	key, err := hkdf.Key(sha256.New, secret, nil, info, n)
	if err != nil {
		panic("devices: deriving a key: " + err.Error())
	}
	return key
}
