package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/afsan7/beam/internal/devices"
	"github.com/afsan7/beam/internal/lineinput"
	"github.com/afsan7/beam/internal/signaling/manual"
	"github.com/pion/webrtc/v4"
)

func runCLI(t *testing.T, e *env, args ...string) (int, string, string) {
	t.Helper()
	var stdout, stderr bytes.Buffer
	if e == nil {
		e = &env{}
	}
	if e.stdin == nil {
		e.stdin = strings.NewReader("")
	}
	e.stdout, e.stderr = &stdout, &stderr
	code := e.run(context.Background(), args)
	return code, stdout.String(), stderr.String()
}

// saveDevice adds a paired device to the store in dir.
func saveDevice(t *testing.T, dir, name string) {
	t.Helper()
	s, err := devices.Load(dir)
	if err != nil {
		t.Fatal(err)
	}
	secret := bytes.Repeat([]byte{byte(len(name))}, devices.SecretSize)
	copy(secret, name) // a different secret per device
	if _, err := s.Add(name, secret, true); err != nil {
		t.Fatal(err)
	}
}

// TestCommandHelp checks every command's help: grouped flags written as
// --long (with any shorthand), and every flag placed in a group.
func TestCommandHelp(t *testing.T) {
	for _, s := range commandSpecs() {
		if s.hidden {
			continue
		}
		fs := specFlags(s)
		placed := map[string]bool{}
		for _, n := range s.hide {
			placed[n] = true
		}
		for _, g := range s.groups {
			for _, n := range g.names {
				if fs.Lookup(n) == nil {
					t.Errorf("%s: group %q lists unknown flag %q", s.name, g.title, n)
				}
				placed[n] = true
			}
		}
		fs.VisitAll(func(f *flag.Flag) {
			if _, short := shorthands[f.Name]; !short && !placed[f.Name] {
				t.Errorf("%s: flag --%s is in no help group", s.name, f.Name)
			}
		})
		code, out, _ := runCLI(t, nil, "help", s.name)
		if code != exitOK || !strings.HasPrefix(out, "Usage: beam "+s.name) {
			t.Errorf("beam help %s = %d:\n%s", s.name, code, out)
		}
		fs.VisitAll(func(f *flag.Flag) {
			if _, short := shorthands[f.Name]; !short && !slices.Contains(s.hide, f.Name) && !strings.Contains(out, "--"+f.Name) {
				t.Errorf("beam help %s does not show --%s", s.name, f.Name)
			}
		})
		if strings.Contains(out, "Flags:\n\n") || strings.HasSuffix(out, ":\n") {
			t.Errorf("beam help %s has an empty heading:\n%s", s.name, out)
		}
	}
	if _, out, _ := runCLI(t, nil, "help", "receive"); !strings.Contains(out, "-o, --out folder") || !strings.Contains(out, "-y, --yes") {
		t.Errorf("shorthands not shown with their long flags:\n%s", out)
	}
	// -h on a command prints the same help, to stderr.
	if code, _, errOut := runCLI(t, nil, "send", "-h"); code != exitOK || !strings.Contains(errOut, "Connection:") {
		t.Errorf("send -h = %d:\n%s", code, errOut)
	}
	if code, _, _ := runCLI(t, nil, "help", "nope"); code != exitUsage {
		t.Errorf("help for an unknown command exited %d", code)
	}
	if _, out, _ := runCLI(t, nil, "help"); !strings.Contains(out, "beam inbox") || strings.Contains(out, "__complete") {
		t.Errorf("beam help lists the wrong commands:\n%s", out)
	}
}

func TestUsageHints(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "missing.txt")
	cases := []struct {
		args []string
		hint string // "" for no usage hint
		says string
	}{
		{[]string{"send", "--nope", "x"}, "Run 'beam send -h' for usage.", "--nope"},
		{[]string{"bogus"}, "Run 'beam help' for usage.", "unknown command"},
		{[]string{"send", missing}, "", "missing.txt: no such file or folder"},
		{[]string{"receive", "7-notaword-badge"}, "", "not a Beam code"},
		{[]string{"receive", "--from", "nobody"}, "", "no saved device"},
	}
	for _, tc := range cases {
		code, _, errOut := runCLI(t, &env{devices: t.TempDir()}, tc.args...)
		if code != exitUsage || !strings.Contains(errOut, tc.says) {
			t.Errorf("beam %v = %d:\n%s", tc.args, code, errOut)
		}
		if hinted := strings.Contains(errOut, "Run '"); hinted != (tc.hint != "") || !strings.Contains(errOut, tc.hint) {
			t.Errorf("beam %v: usage hint %q expected, got:\n%s", tc.args, tc.hint, errOut)
		}
	}
}

func TestAskCode(t *testing.T) {
	desc := webrtc.SessionDescription{Type: webrtc.SDPTypeOffer, SDP: "v=0\r\n"}
	offer, err := manual.Encode(desc)
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		input, code, pasted string
		fails               bool
	}{
		{input: "7-anchor-badge\n", code: "7-anchor-badge"},
		{input: "\n  not-a-code\nbeam receive 7-anchor-badge\n", code: "7-anchor-badge"},
		{input: "beam recv 7-anchor-badge\n", code: "7-anchor-badge"},
		{input: "beam receive --server wss://x 7-anchor-badge\n", code: "7-anchor-badge"},
		{input: offer + "\n", pasted: offer},
		{input: "", fails: true},
	}
	for _, tc := range cases {
		var prompt bytes.Buffer
		e := &env{stderr: &prompt}
		code, pasted, err := e.askCode(context.Background(), &common{}, lineinput.New(strings.NewReader(tc.input)))
		if (err != nil) != tc.fails || code != tc.code || pasted != tc.pasted {
			t.Errorf("input %q: code %q, pasted %q, err %v", tc.input, code, pasted, err)
		}
		if !strings.HasPrefix(prompt.String(), "Code from the sender: ") {
			t.Errorf("prompt: %q", prompt.String())
		}
	}
}

func TestShowCode(t *testing.T) {
	for _, tc := range []struct {
		stdoutTTY, stderrTTY, quiet, qr bool
		wantStdout                      bool
	}{
		{false, true, false, false, true}, // piped: the code alone on stdout for scripts
		{true, true, false, false, false}, // the same terminal: shown once, with instructions
		{true, false, false, false, true}, // stderr redirected: stdout must show it
		{true, true, true, false, true},   // quiet: only stdout says it
		{true, true, false, true, false},
	} {
		var stdout, stderr bytes.Buffer
		e := &env{stdout: &stdout, stderr: &stderr, stdoutTTY: tc.stdoutTTY, tty: tc.stderrTTY}
		if err := e.showCode(&common{quiet: tc.quiet}, nil, "receive", "7-anchor-badge", "", tc.qr); err != nil {
			t.Fatal(err)
		}
		if got := stdout.String() == "7-anchor-badge\n"; got != tc.wantStdout {
			t.Errorf("%+v: stdout %q", tc, stdout.String())
		}
		if !tc.quiet && !strings.Contains(stderr.String(), "beam receive 7-anchor-badge") {
			t.Errorf("%+v: no instructions: %q", tc, stderr.String())
		}
		if qr := strings.Contains(stderr.String(), "█"); qr != tc.qr {
			t.Errorf("%+v: QR code shown = %v", tc, qr)
		}
	}
}

func TestDevicesJSON(t *testing.T) {
	dir := t.TempDir()
	e := func() *env { return &env{devices: dir} }
	if _, out, _ := runCLI(t, e(), "devices", "--json"); strings.TrimSpace(out) != "[]" {
		t.Errorf("no devices: %q", out)
	}
	saveDevice(t, dir, "laptop")
	_, out, _ := runCLI(t, e(), "devices", "--json")
	var list []map[string]any
	if err := json.Unmarshal([]byte(out), &list); err != nil || len(list) != 1 || list[0]["name"] != "laptop" || list[0]["paired"] == nil {
		t.Fatalf("devices --json = %q (%v)", out, err)
	}
	if strings.Contains(strings.ToLower(out), "secret") {
		t.Error("the listing includes the secret")
	}
	if code, _, _ := runCLI(t, e(), "devices", "--json", "remove", "laptop"); code != exitUsage {
		t.Errorf("--json with remove exited %d", code)
	}
}

func TestCompletions(t *testing.T) {
	dir := t.TempDir()
	saveDevice(t, dir, "laptop")
	saveDevice(t, dir, "lab-pc")
	e := &env{devices: dir}
	cases := []struct {
		words []string
		want  []string
		files bool
	}{
		{[]string{""}, slices.Sorted(slices.Values(commandNames())), false},
		{[]string{"se"}, []string{"send", "server"}, false},
		{[]string{"send", "--t"}, []string{"--to", "--turn", "--turn-user"}, false},
		{[]string{"send", "--to", "la"}, []string{"lab-pc", "laptop"}, false},
		{[]string{"send", "--to", "laptop", ""}, nil, true},
		{[]string{"receive", "-o", ""}, nil, true},
		{[]string{"receive", "--server", ""}, nil, false},
		{[]string{"devices", ""}, []string{"list", "remove", "rename"}, false},
		{[]string{"devices", "remove", "lap"}, []string{"laptop"}, false},
		{[]string{"devices", "remove", "laptop", ""}, nil, false},
		{[]string{"inbox", ""}, []string{"install", "status", "uninstall"}, false},
		{[]string{"inbox", "--o"}, []string{"--out"}, false},
		{[]string{"inbox", "install", "--"}, []string{"--out"}, false},
		{[]string{"completion", ""}, []string{"bash", "fish", "zsh"}, false},
		{[]string{"recv", "--f"}, []string{"--from"}, false},
		{[]string{"inbox", "--f"}, nil, false},                                     // --from is hidden for the inbox
		{[]string{"send", "--to", "=", "la"}, []string{"lab-pc", "laptop"}, false}, // bash splits --to=lap
		{[]string{"help", "pa"}, []string{"pair"}, false},
	}
	for _, tc := range cases {
		got, files := e.completions(tc.words)
		if !slices.Equal(got, tc.want) || files != tc.files {
			t.Errorf("complete %q = %q (files %v), want %q (files %v)", tc.words, got, files, tc.want, tc.files)
		}
	}
	code, out, _ := runCLI(t, &env{devices: dir}, "__complete", "devices", "rename", "")
	if code != exitOK || out != "lab-pc\nlaptop\n:none\n" {
		t.Errorf("__complete output = %q", out)
	}
}

// TestBashCompletion runs the bash script against this test binary, which
// stands in for beam.
func TestBashCompletion(t *testing.T) {
	bash, err := exec.LookPath("bash")
	if err != nil || runtime.GOOS == "windows" {
		t.Skip("no bash")
	}
	bin := t.TempDir()
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	wrapper := "#!/bin/sh\nBEAM_TEST_AS_CLI=1 exec '" + self + "' \"$@\"\n"
	if err := os.WriteFile(filepath.Join(bin, "beam"), []byte(wrapper), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(bin, "notes.txt"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	script := completionScripts["bash"] + `
show() { COMP_WORDS=("$@"); COMP_CWORD=$(( ${#COMP_WORDS[@]} - 1 )); _beam_complete; echo "${COMPREPLY[*]}"; }
show beam se
show beam devices ''
show beam send no
`
	cmd := exec.Command(bash, "--norc", "-c", script)
	cmd.Dir = bin
	cmd.Env = append(os.Environ(), "PATH="+bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("bash: %v\n%s", err, out)
	}
	if want := "send server\nlist remove rename\nnotes.txt\n"; string(out) != want {
		t.Errorf("bash completion:\n%q\nwant\n%q", out, want)
	}
}

func TestCompletionScripts(t *testing.T) {
	for shell, script := range completionScripts {
		code, out, _ := runCLI(t, nil, "completion", shell)
		if code != exitOK || out != script {
			t.Errorf("completion %s = %d", shell, code)
		}
		path, err := exec.LookPath(shell)
		if err != nil || runtime.GOOS == "windows" {
			continue
		}
		f := filepath.Join(t.TempDir(), "beam."+shell)
		if err := os.WriteFile(f, []byte(script), 0o644); err != nil {
			t.Fatal(err)
		}
		if out, err := exec.Command(path, "-n", f).CombinedOutput(); err != nil {
			t.Errorf("%s script does not parse: %v\n%s", shell, err, out)
		}
	}
	if code, _, _ := runCLI(t, nil, "completion", "tcsh"); code != exitUsage {
		t.Errorf("unsupported shell exited %d", code)
	}
}

func TestManPage(t *testing.T) {
	var b bytes.Buffer
	writeMan(&b, "v0.1.0", time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC))
	page := b.String()
	for _, want := range []string{`.TH BEAM 1 2026-12-01 "beam v0.1.0"`, ".SH EXIT STATUS", `\fB\-\-to name\fR`, "BEAM_SERVER"} {
		if !strings.Contains(page, want) {
			t.Errorf("man page lacks %q", want)
		}
	}
	for _, s := range commandSpecs() {
		if !s.hidden && s.name != "help" && !strings.Contains(page, `.SS "beam `+s.name) {
			t.Errorf("man page lacks a section for %s", s.name)
		}
	}
	if mandoc, err := exec.LookPath("mandoc"); err == nil {
		cmd := exec.Command(mandoc, "-T", "lint", "-W", "warning")
		cmd.Stdin = strings.NewReader(page)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Errorf("mandoc lint: %v\n%s", err, out)
		}
	}
}

// fakeSystem records the service commands the inbox runs, and whether a
// launchd job is loaded.
type fakeSystem struct {
	ran    [][]string
	status string
	loaded bool
}

func (f *fakeSystem) run(args []string) ([]byte, error) {
	f.ran = append(f.ran, args)
	switch {
	case slices.Contains(args, "bootstrap"):
		f.loaded = true
	case slices.Contains(args, "bootout"):
		f.loaded = false
	case slices.Contains(args, "print"):
		if !f.loaded {
			return nil, errors.New("not loaded")
		}
		return []byte(f.status), nil
	case slices.Contains(args, "is-active"):
		return []byte(f.status), nil
	}
	return nil, nil
}

func TestInboxService(t *testing.T) {
	for _, goos := range []string{"darwin", "linux"} {
		t.Run(goos, func(t *testing.T) {
			home, devs := t.TempDir(), t.TempDir()
			out := filepath.Join(t.TempDir(), "50% off $HOME \"quoted\" & <more>")
			sys := &fakeSystem{}
			newEnv := func() *env {
				return &env{home: home, goos: goos, devices: devs, executable: "/opt/my beam/beam", runCmd: sys.run, getenv: func(string) string { return "" }}
			}
			if code, _, errOut := runCLI(t, newEnv(), "inbox", "install"); code != exitUsage || !strings.Contains(errOut, "pair one") {
				t.Fatalf("install with no devices = %d:\n%s", code, errOut)
			}
			saveDevice(t, devs, "laptop")
			code, _, errOut := runCLI(t, newEnv(), "inbox", "install", "--out", out)
			if code != exitOK || !strings.Contains(errOut, "laptop") || !strings.Contains(errOut, "without asking") {
				t.Fatalf("install = %d:\n%s", code, errOut)
			}
			svc, err := newEnv().inboxService("/opt/my beam/beam", out)
			if err != nil {
				t.Fatal(err)
			}
			content, err := os.ReadFile(svc.path)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(content, svc.content) {
				t.Error("service file differs from what was generated")
			}
			if got := savedOut(goos, content); got != out {
				t.Errorf("saved folder read back as %q, want %q", got, out)
			}
			if goos == "darwin" {
				if got := plistStrings(content); !slices.Equal(got[1:8], []string{"/opt/my beam/beam", "receive", "--inbox", "--wait-for-devices", "--yes", "--out", out}) {
					t.Errorf("program arguments %q", got)
				}
				if plutil, err := exec.LookPath("plutil"); err == nil {
					if msg, err := exec.Command(plutil, "-lint", svc.path).CombinedOutput(); err != nil {
						t.Errorf("plutil: %v %s", err, msg)
					}
				}
			} else {
				exec := ""
				for _, l := range strings.Split(string(content), "\n") {
					if strings.HasPrefix(l, "ExecStart=") {
						exec = l
					}
				}
				if !strings.Contains(exec, `50%% off $$HOME \"quoted\"`) {
					t.Errorf("ExecStart not quoted for systemd: %s", exec)
				}
				if got := systemdArgs(strings.TrimPrefix(exec, "ExecStart=")); !slices.Equal(got, []string{"/opt/my beam/beam", "receive", "--inbox", "--wait-for-devices", "--yes", "--out", out}) {
					t.Errorf("ExecStart arguments %q", got)
				}
			}
			if !slices.ContainsFunc(sys.ran, func(c []string) bool { return slices.Equal(c, svc.start[len(svc.start)-1]) }) {
				t.Errorf("service not started: %q", sys.ran)
			}

			sys.status = map[string]string{"darwin": "state = running\n", "linux": "active\n"}[goos]
			_, stdout, _ := runCLI(t, newEnv(), "inbox", "status")
			if !strings.Contains(stdout, "Background inbox: running") || !strings.Contains(stdout, "Saves to: "+out) {
				t.Errorf("status:\n%s", stdout)
			}
			if code, _, _ := runCLI(t, newEnv(), "inbox", "uninstall"); code != exitOK {
				t.Fatalf("uninstall = %d", code)
			}
			if _, err := os.Stat(svc.path); !os.IsNotExist(err) {
				t.Error("service file left after uninstall")
			}
			if _, stdout, _ := runCLI(t, newEnv(), "inbox", "status"); !strings.Contains(stdout, "not installed") {
				t.Errorf("status after uninstall:\n%s", stdout)
			}
		})
	}
	e := &env{goos: "windows", home: t.TempDir(), runCmd: (&fakeSystem{}).run}
	if code, _, errOut := runCLI(t, e, "inbox", "install"); code != exitUsage || !strings.Contains(errOut, "not supported") {
		t.Errorf("install on windows = %d:\n%s", code, errOut)
	}
	if code, _, errOut := runCLI(t, &env{devices: t.TempDir()}, "inbox"); code != exitUsage || !strings.Contains(errOut, "no saved devices") {
		t.Errorf("plain inbox with no devices = %d:\n%s", code, errOut)
	}
	if code, _, errOut := runCLI(t, nil, "inbox", "--help"); code != exitOK || !strings.Contains(errOut, "Usage: beam inbox") {
		t.Errorf("inbox --help = %d:\n%s", code, errOut)
	}
}

func TestHelpEdgeCases(t *testing.T) {
	if code, _, errOut := runCLI(t, nil, "recv", "-h"); code != exitOK || !strings.Contains(errOut, "Usage: beam receive") {
		t.Errorf("recv -h = %d:\n%s", code, errOut)
	}
	if _, _, errOut := runCLI(t, nil, "recv", "--bogus"); !strings.Contains(errOut, "beam receive -h") {
		t.Errorf("recv --bogus hint:\n%s", errOut)
	}
	if _, out, _ := runCLI(t, nil, "help", "server"); strings.Contains(out, "-q,") {
		t.Errorf("server help shows a -q it does not have:\n%s", out)
	}
	for _, args := range [][]string{{"man", "-h"}, {"inbox", "status", "-h"}, {"inbox", "uninstall", "--help"}} {
		if code, _, errOut := runCLI(t, nil, args...); code != exitOK || !strings.Contains(errOut, "Usage: beam "+args[0]) {
			t.Errorf("%v = %d:\n%s", args, code, errOut)
		}
	}
	// Flags may come before the inbox's subcommand.
	home := t.TempDir()
	e := &env{home: home, goos: "linux", devices: t.TempDir(), executable: "/bin/beam", runCmd: (&fakeSystem{}).run, getenv: func(string) string { return "" }}
	saveDevice(t, e.devices, "laptop")
	out := filepath.Join(t.TempDir(), "in")
	if code, _, errOut := runCLI(t, e, "inbox", "-o", out, "install"); code != exitOK || !strings.Contains(errOut, out) {
		t.Errorf("inbox -o DIR install = %d:\n%s", code, errOut)
	}
}

func TestQRColors(t *testing.T) {
	var plain, colored bytes.Buffer
	if err := writeQR(&plain, "beam receive 7-anchor-badge", false); err != nil {
		t.Fatal(err)
	}
	if err := writeQR(&colored, "beam receive 7-anchor-badge", true); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(plain.String(), "\x1b[") || !strings.Contains(colored.String(), "\x1b[30;107m") {
		t.Error("colors used in the wrong mode")
	}
}

func TestInboxEdgeCases(t *testing.T) {
	for _, tc := range []struct {
		args []string
		says string
	}{
		{[]string{"inbox", "7-anchor-badge"}, "unknown subcommand"},
		{[]string{"inbox", "--manual"}, "--manual does not apply"},
		{[]string{"inbox", "--from=laptop"}, "--from does not apply"},
		{[]string{"send", "--qr", "--json", "x"}, "--qr"},
		{[]string{"pair", "--qr", "--json"}, "--qr"},
	} {
		if code, _, errOut := runCLI(t, &env{devices: t.TempDir()}, tc.args...); code != exitUsage || !strings.Contains(errOut, tc.says) {
			t.Errorf("%v = %d:\n%s", tc.args, code, errOut)
		}
	}
	code, _, errOut := runCLI(t, nil, "inbox", "install", "-h")
	if code != exitOK || !strings.Contains(errOut, "Usage: beam inbox install") || strings.Contains(errOut, "--server") {
		t.Errorf("inbox install -h = %d:\n%s", code, errOut)
	}
	if code, out, _ := runCLI(t, nil, "help", "recv"); code != exitOK || !strings.Contains(out, "Usage: beam receive") {
		t.Errorf("help recv = %d", code)
	}
}

// TestInboxWaitsForDevices checks that the background inbox waits for a
// device rather than exiting (and being restarted) when none is paired.
func TestInboxWaitsForDevices(t *testing.T) {
	var stderr syncBuffer
	e := lanEnv(freeUDPPort(t), t.TempDir(), "", io.Discard, &stderr)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan int, 1)
	go func() {
		done <- e.run(ctx, []string{"receive", "--inbox", "--wait-for-devices", "--yes", "--out", t.TempDir()})
	}()
	deadline := time.Now().Add(10 * time.Second)
	for !strings.Contains(stderr.String(), "waiting for one") && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	if code := <-done; code != exitInterrupted || !strings.Contains(stderr.String(), "No paired devices") {
		t.Errorf("exit %d:\n%s", code, stderr.String())
	}
}

func TestFinalReviewFixes(t *testing.T) {
	// Flag errors: two dashes for long flags, one for shorthands.
	for args, want := range map[string]string{
		"receive -o":          "flag needs a value: -o",
		"receive --yes=maybe": `invalid boolean value "maybe" for --yes`,
		"send -z x":           "unknown flag -z",
	} {
		if _, _, errOut := runCLI(t, nil, strings.Fields(args)...); !strings.Contains(errOut, want) {
			t.Errorf("beam %s:\n%s\nwant %q", args, errOut, want)
		}
	}
	for _, args := range [][]string{
		{"receive", "--wait-for-devices", "7-anchor-badge"},
		{"send", "--qr", "-q", "x"},
	} {
		if code, _, _ := runCLI(t, nil, args...); code != exitUsage {
			t.Errorf("%v exited %d", args, code)
		}
	}
	// A mistyped code is explained even when the prompt is hidden.
	var stderr bytes.Buffer
	e := &env{stderr: &stderr}
	if _, _, err := e.askCode(context.Background(), &common{quiet: true}, lineinput.New(strings.NewReader("oops\n"))); err == nil || !strings.Contains(stderr.String(), "not a Beam code") {
		t.Errorf("quiet askCode: %v %q", err, stderr.String())
	}
	// The systemd unit passes on XDG_CONFIG_HOME, where saved devices are.
	cfg := filepath.Join(t.TempDir(), "my 50% cfg")
	le := &env{home: t.TempDir(), goos: "linux", getenv: func(k string) string {
		if k == "XDG_CONFIG_HOME" {
			return cfg
		}
		return ""
	}}
	svc, err := le.inboxService("/bin/beam", "/tmp/out")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(svc.content), `Environment="XDG_CONFIG_HOME=`+strings.ReplaceAll(cfg, "%", "%%")+`"`) || !strings.HasPrefix(svc.path, cfg) {
		t.Errorf("unit at %s:\n%s", svc.path, svc.content)
	}
	for _, sub := range []string{"status", "uninstall"} {
		if code, _, errOut := runCLI(t, nil, "inbox", sub, "-h"); code != exitOK || !strings.Contains(errOut, "Usage: beam inbox "+sub) {
			t.Errorf("inbox %s -h = %d:\n%s", sub, code, errOut)
		}
	}
	var b bytes.Buffer
	writeMan(&b, "v0.1.0", time.Now())
	if !strings.Contains(b.String(), ".PP\nFlags beat environment variables") {
		t.Error("the precedence sentence is not its own paragraph")
	}
}
