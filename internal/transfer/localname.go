package transfer

import (
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"unicode/utf8"

	"github.com/afsan7/beam/internal/protocol"
)

// ErrNameCollision means two entries of a manifest would be the same file or
// folder on this computer, though their names differ on the sender's.
var ErrNameCollision = errors.New("file names collide on this computer")

// localKey is how this computer's file system is likely to compare a path:
// after Windows name mapping, and folded the way the platform's default file
// system folds names (see foldName). Manifests already refuse names that
// differ only in case, everywhere.
func localKey(p string) string {
	return foldName(displayPath(p))
}

// checkLocalNames rejects manifests with entries that would collide here: two
// entries with the same local key, or a file whose key is also a folder on
// another entry's path. Without this, the later one would fail mid-transfer.
func checkLocalNames(m protocol.Manifest) error {
	seen := make(map[string]string, len(m.Entries))
	keys := make([]string, 0, len(m.Entries))
	var fileKeys []string
	for _, e := range m.Entries {
		k := localKey(e.Path)
		if prev, dup := seen[k]; dup {
			return collision(prev, e.Path)
		}
		seen[k] = e.Path
		keys = append(keys, k)
		if !e.Dir {
			fileKeys = append(fileKeys, k)
		}
	}
	if file, other, ok := protocol.PrefixConflict(fileKeys, keys); ok {
		return collision(seen[file], seen[other])
	}
	return nil
}

func collision(a, b string) error {
	return fmt.Errorf("%w: %q and %q would be the same name here", ErrNameCollision, protocol.SanitizeText(a), protocol.SanitizeText(b))
}

// displayPath is how a saved path (in manifest form) appears on this
// computer, slash-separated.
func displayPath(rel string) string { return filepath.ToSlash(localPath(rel)) }

// windowsComponent turns one path component into a plain Windows file name:
// characters Windows reserves become '_', a trailing dot or space gets a '_'
// after it, and device names (CON, COM1, COM¹, CONIN$, ...) get a '_' in
// front, matching what Go's os.Root on Windows refuses. The result is cut to
// fit one component.
func windowsComponent(c string) string {
	c = strings.Map(func(r rune) rune {
		if r < 0x20 || strings.ContainsRune(`<>:"|?*\`, r) {
			return '_'
		}
		return r
	}, c)
	// Make room for the escapes first, so trimming never removes them;
	// trimming can change what needs escaping, so check again each time.
	for {
		trailing := strings.HasSuffix(c, ".") || strings.HasSuffix(c, " ")
		base, _, _ := strings.Cut(c, ".")
		device := windowsDevice(base)
		room := protocol.MaxComponentLen
		if trailing {
			room--
		}
		if device {
			room--
		}
		if len(c) <= room {
			if trailing {
				c += "_"
			}
			if device {
				c = "_" + c
			}
			return c
		}
		_, size := utf8.DecodeLastRuneInString(c)
		c = c[:len(c)-size]
	}
}

// windowsDevice reports a Windows device name, ignoring case and trailing
// spaces.
func windowsDevice(base string) bool {
	b := strings.ToUpper(strings.TrimRight(base, " "))
	switch b {
	case "CON", "PRN", "AUX", "NUL", "CONIN$", "CONOUT$":
		return true
	}
	if strings.HasPrefix(b, "COM") || strings.HasPrefix(b, "LPT") {
		switch b[3:] {
		case "1", "2", "3", "4", "5", "6", "7", "8", "9", "¹", "²", "³":
			return true
		}
	}
	return false
}
