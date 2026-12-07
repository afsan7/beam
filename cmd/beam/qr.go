package main

import (
	"fmt"
	"io"
	"strings"

	"rsc.io/qr"
)

// writeQR draws text as a QR code with Unicode half blocks, two module rows
// per line, inside the 4-module light border the QR standard asks for. On a
// terminal (color) it sets black on white itself, so the code reads the same
// whatever the terminal's theme; elsewhere it assumes dark text on a light
// page.
func writeQR(w io.Writer, text string, color bool) error {
	code, err := qr.Encode(text, qr.M)
	if err != nil {
		return err
	}
	const quiet = 4
	dark := func(x, y int) bool { return code.Black(x-quiet, y-quiet) }
	n := code.Size + 2*quiet
	var b strings.Builder
	b.WriteByte('\n')
	for y := 0; y < n; y += 2 {
		b.WriteString("    ")
		if color {
			b.WriteString("\x1b[30;107m") // black on bright white
		}
		for x := 0; x < n; x++ {
			top, bottom := dark(x, y), y+1 < n && dark(x, y+1)
			switch {
			case top && bottom:
				b.WriteString("█")
			case top:
				b.WriteString("▀")
			case bottom:
				b.WriteString("▄")
			default:
				b.WriteString(" ")
			}
		}
		if color {
			b.WriteString("\x1b[0m")
		}
		b.WriteByte('\n')
	}
	_, err = fmt.Fprintln(w, b.String())
	return err
}
