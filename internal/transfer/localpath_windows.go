//go:build windows

package transfer

import (
	"path/filepath"
	"strings"
)

// localPath converts a validated manifest path to a Windows path, replacing
// characters and names Windows reserves so every component stays a plain name
// (no drive letters, alternate data streams, or device names).
func localPath(p string) string {
	parts := strings.Split(p, "/")
	for i, c := range parts {
		parts[i] = windowsComponent(c)
	}
	return filepath.Join(parts...)
}

func windowsComponent(c string) string {
	c = strings.Map(func(r rune) rune {
		if r < 0x20 || strings.ContainsRune(`<>:"|?*\`, r) {
			return '_'
		}
		return r
	}, c)
	if strings.HasSuffix(c, ".") || strings.HasSuffix(c, " ") {
		c += "_"
	}
	base, _, _ := strings.Cut(c, ".")
	switch strings.ToUpper(strings.TrimRight(base, " ")) {
	case "CON", "PRN", "AUX", "NUL",
		"COM1", "COM2", "COM3", "COM4", "COM5", "COM6", "COM7", "COM8", "COM9",
		"LPT1", "LPT2", "LPT3", "LPT4", "LPT5", "LPT6", "LPT7", "LPT8", "LPT9":
		c = "_" + c
	}
	return c
}
