//go:build windows

package transfer

import (
	"path/filepath"
	"strings"
)

// localPath converts a validated manifest path to a Windows path whose every
// component is a plain name (no drive letters, alternate data streams, or
// device names).
func localPath(p string) string {
	parts := strings.Split(p, "/")
	for i, c := range parts {
		parts[i] = windowsComponent(c)
	}
	return filepath.Join(parts...)
}
