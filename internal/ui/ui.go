// Package ui presents transfer progress: a live progress bar on terminals,
// plain status lines otherwise, or newline-delimited JSON events for scripts.
// Human-readable output goes to stderr so stdout stays clean for the signaling
// line and JSON events.
package ui

import (
	"encoding/json"
	"fmt"
	"io"
	"path"
	"strings"
	"sync"
	"time"

	"github.com/afsan7/beam/internal/protocol"
	"github.com/afsan7/beam/internal/transfer"
	"github.com/vbauerster/mpb/v8"
	"github.com/vbauerster/mpb/v8/decor"
)

// Mode selects how progress is shown.
type Mode int

// Modes.
const (
	// Plain prints status lines.
	Plain Mode = iota
	// Live adds a progress bar; use it only when stderr is a terminal.
	Live
	// JSON writes one JSON event per line to stdout.
	JSON
	// Quiet prints nothing; errors are left to the caller.
	Quiet
)

// Reporter is a transfer.Reporter that can also summarize the outcome.
type Reporter interface {
	transfer.Reporter
	// Signal presents an encoded signaling line (JSON mode only; other modes
	// let the signaler print it).
	Signal(kind, encoded string) error
	// Finish ends live output and prints a summary of a successful transfer.
	Finish(res transfer.Result, err error)
}

// New returns a reporter for mode. sending selects wording for the sender.
func New(mode Mode, stdout, stderr io.Writer, sending bool) Reporter {
	switch mode {
	case JSON:
		return &jsonReporter{w: stdout, enc: json.NewEncoder(stdout)}
	case Quiet:
		return quietReporter{}
	}
	return &textReporter{w: stderr, live: mode == Live, sending: sending}
}

// FormatBytes renders n in binary units, such as "1.5 MiB".
func FormatBytes(n int64) string {
	const unit = 1024
	if n < unit {
		return fmt.Sprintf("%d B", n)
	}
	div, exp := int64(unit), 0
	for m := n / unit; m >= unit; m /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %ciB", float64(n)/float64(div), "KMGTPE"[exp])
}

// Plural returns "1 file" or "n files".
func Plural(n int, word string) string {
	if n == 1 {
		return "1 " + word
	}
	return fmt.Sprintf("%d %ss", n, word)
}

// Item is one top-level file or folder of a manifest.
type Item struct {
	Name  string
	Dir   bool
	Files int   // files inside a folder
	Bytes int64 // total size
}

// Items lists a manifest's top-level files and folders in manifest order,
// with folder totals, so a prompt can describe a large tree in a few lines.
func Items(m protocol.Manifest) []Item {
	var items []Item
	index := map[string]int{}
	for _, e := range m.Entries {
		top, _, nested := strings.Cut(e.Path, "/")
		i, ok := index[top]
		if !ok {
			i = len(items)
			index[top] = i
			items = append(items, Item{Name: top, Dir: nested || e.Dir})
		}
		if nested {
			items[i].Dir = true
		}
		if !e.Dir {
			if nested {
				items[i].Files++
			}
			items[i].Bytes += e.Size
		}
	}
	return items
}

// Summary describes a manifest, such as "3 files, 1.5 MiB".
func Summary(m protocol.Manifest) string {
	return fmt.Sprintf("%s, %s", Plural(m.Files(), "file"), FormatBytes(m.Total))
}

func rate(bytes int64, d time.Duration) string {
	if d <= 0 {
		return ""
	}
	return FormatBytes(int64(float64(bytes)/d.Seconds())) + "/s"
}

type quietReporter struct{}

func (quietReporter) Status(string)                   {}
func (quietReporter) Notice(string)                   {}
func (quietReporter) Start(protocol.Manifest)         {}
func (quietReporter) FileStart(protocol.Entry)        {}
func (quietReporter) Progress(int64)                  {}
func (quietReporter) FileDone(protocol.Entry, string) {}
func (quietReporter) Signal(string, string) error     { return nil }
func (quietReporter) Finish(transfer.Result, error)   {}

// textReporter prints status lines, with an optional live progress bar while
// files move. Lines printed during the transfer go above the bar.
type textReporter struct {
	w       io.Writer
	live    bool
	sending bool

	mu   sync.Mutex
	p    *mpb.Progress
	bar  *mpb.Bar
	last string
	// quietFiles suppresses a line per file for large transfers.
	quietFiles bool
}

// perFileLimit is the largest transfer that gets a line per file.
const perFileLimit = 20

func (r *textReporter) println(line string) {
	if r.p != nil {
		fmt.Fprintln(r.p, line)
		return
	}
	fmt.Fprintln(r.w, line)
}

func (r *textReporter) Notice(msg string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.println(msg)
}

func (r *textReporter) Status(msg string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if msg == r.last {
		return
	}
	r.last = msg
	r.println(msg + "…")
}

func (r *textReporter) Start(m protocol.Manifest) {
	r.mu.Lock()
	defer r.mu.Unlock()
	verb := "Receiving"
	if r.sending {
		verb = "Sending"
	}
	r.println(fmt.Sprintf("%s %s", verb, Summary(m)))
	r.quietFiles = m.Files() > perFileLimit
	if !r.live || m.Total == 0 {
		return
	}
	r.p = mpb.New(mpb.WithOutput(r.w), mpb.WithWidth(32), mpb.WithRefreshRate(150*time.Millisecond))
	r.bar = r.p.AddBar(m.Total,
		mpb.BarFillerClearOnComplete(),
		mpb.PrependDecorators(
			decor.CountersKibiByte("% .1f / % .1f", decor.WCSyncSpaceR),
		),
		mpb.AppendDecorators(
			decor.OnComplete(decor.Percentage(decor.WC{W: 5}), ""),
			decor.Name("  "),
			decor.OnComplete(decor.AverageSpeed(decor.SizeB1024(0), "% .1f", decor.WCSyncSpace), ""),
			decor.Name("  "),
			decor.OnComplete(decor.AverageETA(decor.ET_STYLE_GO), ""),
		),
	)
}

func (r *textReporter) FileStart(protocol.Entry) {}

func (r *textReporter) Progress(n int64) {
	r.mu.Lock()
	bar := r.bar
	r.mu.Unlock()
	if bar != nil {
		bar.IncrInt64(n)
	}
}

func (r *textReporter) FileDone(e protocol.Entry, dest string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	switch {
	case r.quietFiles && path.Base(dest) != path.Base(e.Path):
		// Still say when a file was saved under another name (a renamed
		// folder alone is announced once, when the transfer starts).
		r.println(fmt.Sprintf("  %s saved as %s", protocol.SanitizeText(e.Path), protocol.SanitizeText(dest)))
	case r.quietFiles:
	case r.sending:
		r.println(fmt.Sprintf("  ✓ %s (%s)", protocol.SanitizeText(e.Path), FormatBytes(e.Size)))
	case path.Base(dest) != path.Base(e.Path):
		r.println(fmt.Sprintf("  ✓ %s (%s, saved as %s)", protocol.SanitizeText(e.Path), FormatBytes(e.Size), protocol.SanitizeText(dest)))
	default:
		r.println(fmt.Sprintf("  ✓ %s (%s)", protocol.SanitizeText(dest), FormatBytes(e.Size)))
	}
}

func (r *textReporter) Signal(string, string) error { return nil }

func (r *textReporter) Finish(res transfer.Result, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.p != nil {
		if err == nil {
			r.bar.SetTotal(-1, true)
		} else {
			r.bar.Abort(false)
		}
		r.p.Wait()
		r.p, r.bar = nil, nil
	}
	if err != nil {
		return
	}
	verb := "Received"
	if r.sending {
		verb = "Sent"
	}
	line := fmt.Sprintf("%s %s, %s", verb, Plural(res.Files, "file"), FormatBytes(res.Bytes))
	if res.Resumed > 0 {
		line += fmt.Sprintf(" (%s of it from an earlier attempt)", FormatBytes(res.Resumed))
	}
	line += " in " + res.Duration.Round(10*time.Millisecond).String()
	if moved := res.Bytes - res.Resumed; moved > 0 {
		if s := rate(moved, res.Duration); s != "" {
			line += " (" + s + ")"
		}
	}
	fmt.Fprintln(r.w, line)
}

// jsonReporter writes one event object per line.
type jsonReporter struct {
	w   io.Writer
	enc *json.Encoder

	mu       sync.Mutex
	total    int64
	done     int64
	lastEmit time.Time
}

type event struct {
	Event   string  `json:"event"`
	Message string  `json:"message,omitempty"`
	Code    string  `json:"code,omitempty"`
	Path    string  `json:"path,omitempty"`
	Saved   string  `json:"saved,omitempty"`
	Files   int     `json:"files,omitempty"`
	Bytes   int64   `json:"bytes,omitempty"`
	Total   int64   `json:"total,omitempty"`
	Resumed int64   `json:"resumed,omitempty"`
	Seconds float64 `json:"seconds,omitempty"`
}

func (r *jsonReporter) emit(e event) {
	_ = r.enc.Encode(e)
}

func (r *jsonReporter) Notice(msg string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.emit(event{Event: "notice", Message: msg})
}

func (r *jsonReporter) Status(msg string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.emit(event{Event: "status", Message: msg})
}

func (r *jsonReporter) Start(m protocol.Manifest) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.total = m.Total
	r.emit(event{Event: "start", Files: m.Files(), Total: m.Total})
}

func (r *jsonReporter) FileStart(protocol.Entry) {}

func (r *jsonReporter) Progress(n int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.done += n
	if time.Since(r.lastEmit) < 250*time.Millisecond && r.done < r.total {
		return
	}
	r.lastEmit = time.Now()
	r.emit(event{Event: "progress", Bytes: r.done, Total: r.total})
}

func (r *jsonReporter) FileDone(e protocol.Entry, dest string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.emit(event{Event: "file", Path: e.Path, Saved: dest, Bytes: e.Size})
}

func (r *jsonReporter) Signal(kind, encoded string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.enc.Encode(event{Event: kind, Code: encoded})
}

func (r *jsonReporter) Finish(res transfer.Result, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err != nil {
		r.emit(event{Event: "error", Message: err.Error()})
		return
	}
	r.emit(event{Event: "done", Files: res.Files, Bytes: res.Bytes, Resumed: res.Resumed, Seconds: res.Duration.Seconds()})
}
