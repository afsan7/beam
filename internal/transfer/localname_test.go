package transfer

import (
	"errors"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/afsan7/beam/internal/protocol"
)

func TestWindowsComponent(t *testing.T) {
	cases := map[string]string{
		"plain.txt":    "plain.txt",
		"a:b?c.txt":    "a_b_c.txt",
		"trail.":       "trail._",
		"space ":       "space _",
		"CON":          "_CON",
		"con.txt":      "_con.txt",
		"COM1":         "_COM1",
		"COM\u00b9":    "_COM\u00b9",
		"lpt\u00b3.md": "_lpt\u00b3.md",
		"CONIN$":       "_CONIN$",
		"conout$.log":  "_conout$.log",
		"COM10":        "COM10",
		"LPT0":         "LPT0",
		"CONSOLE":      "CONSOLE",
	}
	for in, want := range cases {
		if got := windowsComponent(in); got != want {
			t.Errorf("windowsComponent(%q) = %q, want %q", in, got, want)
		}
	}
	for _, in := range []string{
		strings.Repeat("a", protocol.MaxComponentLen-1) + ".",
		"CON." + strings.Repeat("b", 249) + " c",
		strings.Repeat("é", 127) + " ",
		"COM1." + strings.Repeat("x", 250),
	} {
		got := windowsComponent(in)
		if len(got) > protocol.MaxComponentLen || !utf8.ValidString(got) {
			t.Errorf("windowsComponent(%.20q...) = %d bytes, valid=%v", in, len(got), utf8.ValidString(got))
		}
		if strings.HasSuffix(got, ".") || strings.HasSuffix(got, " ") {
			t.Errorf("windowsComponent(%.20q...) still ends in a dot or space: %q", in, got[len(got)-5:])
		}
		base, _, _ := strings.Cut(got, ".")
		if windowsDevice(base) {
			t.Errorf("windowsComponent(%.20q...) is still a device name", in)
		}
	}
}

func TestCheckLocalNames(t *testing.T) {
	nfc, nfd := "caf\u00e9", "cafe\u0301"
	cases := map[string]protocol.Manifest{
		"same name in two Unicode forms": {Entries: []protocol.Entry{{ID: 0, Path: nfc}, {ID: 1, Path: nfd}}},
		"file and folder in two forms":   {Entries: []protocol.Entry{{ID: 0, Path: "top/" + nfc}, {ID: 1, Path: "top/" + nfd + "/x"}}},
	}
	for name, m := range cases {
		err := checkLocalNames(m)
		// Only macOS's file system treats the two Unicode forms as one name.
		if want := runtime.GOOS == "darwin"; errors.Is(err, ErrNameCollision) != want {
			t.Errorf("%s: %v (collision expected: %v)", name, err, want)
		}
	}
	// Deep paths are checked in linear time, not once per ancestor.
	deep := protocol.Manifest{}
	for i := range 2000 {
		deep.Entries = append(deep.Entries, protocol.Entry{ID: i, Path: strings.Repeat("d/", 1000) + strconv.Itoa(i)})
	}
	start := time.Now()
	if err := checkLocalNames(deep); err != nil {
		t.Fatal(err)
	}
	if d := time.Since(start); d > 5*time.Second {
		t.Fatalf("deep manifest took %v", d)
	}
	ok := protocol.Manifest{Entries: []protocol.Entry{{ID: 0, Path: "top", Dir: true}, {ID: 1, Path: "top/" + nfc}, {ID: 2, Path: "top/cafe"}}}
	if err := checkLocalNames(ok); err != nil {
		t.Fatalf("distinct names rejected: %v", err)
	}
}
