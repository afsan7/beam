package main

import (
	"bytes"
	"context"
	"encoding/xml"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/afsan7/beam/internal/netconfig"
)

// beam inbox: 'beam receive --inbox', and a background service that runs it
// whenever the user is logged in (launchd on macOS, systemd on Linux).

const (
	launchdLabel = "com.github.afsan7.beam.inbox"
	systemdUnit  = "beam-inbox.service"
)

type inboxInstallOpts struct{ out string }

func (o *inboxInstallOpts) register(fs *flag.FlagSet) {
	fs.StringVar(&o.out, "out", "", "`folder` to save files in (default ~/Beam on macOS, ~/Downloads elsewhere)")
	fs.StringVar(&o.out, "o", "", "shorthand for --out")
}

// installSpec is the help for 'beam inbox install'.
var installSpec = cmdSpec{
	name: "inbox install", args: "[--out DIR]",
	desc:     "Run the inbox in the background whenever you are logged in, saving what paired computers send into --out without asking.",
	register: func(fs *flag.FlagSet) { new(inboxInstallOpts).register(fs) },
	groups:   []flagGroup{{"Options", []string{"out"}}},
}

func (e *env) inbox(ctx context.Context, args []string) error {
	// The subcommand is the first word that is not a flag or a flag's value,
	// so 'beam inbox -o ~/x install' works too.
	s, _ := findSpec("inbox")
	if words := positionals(args, specFlags(s)); len(words) > 0 {
		sub := words[0]
		if i := slices.Index(args, sub); i >= 0 && slices.Contains(s.subs, sub) {
			rest := append(slices.Clone(args[:i]), args[i+1:]...)
			switch sub {
			case "install":
				return e.inboxInstall(rest)
			case "uninstall":
				return e.inboxUninstall(rest)
			case "status":
				return e.inboxStatus(rest)
			}
		}
	}
	if words := positionals(args, specFlags(s)); len(words) > 0 {
		return usagef("inbox: unknown subcommand %q (install, uninstall, or status)", words[0])
	}
	for _, a := range args {
		if a == "--" {
			break
		}
		if isHelp(a) {
			return flag.ErrHelp // run prints the inbox's help
		}
		name, _, _ := strings.Cut(strings.TrimLeft(a, "-"), "=")
		if strings.HasPrefix(a, "-") && slices.Contains([]string{"from", "inbox", "manual"}, name) {
			return usagef("inbox: --%s does not apply here", name)
		}
	}
	return e.receive(ctx, append([]string{"--inbox"}, args...))
}

func isHelp(arg string) bool { return arg == "-h" || arg == "-help" || arg == "--help" }

// service is the background inbox for this system.
type service struct {
	path    string // the launchd agent or systemd unit
	content []byte
	log     string // where its output goes
	start   [][]string
	stop    [][]string
	status  []string
}

// osName returns the operating system, which tests may override.
func (e *env) osName() string {
	if e.goos != "" {
		return e.goos
	}
	return runtime.GOOS
}

func (e *env) homeDir() (string, error) {
	if e.home != "" {
		return e.home, nil
	}
	return os.UserHomeDir()
}

func (e *env) runCommand(args []string) ([]byte, error) {
	if e.runCmd != nil {
		return e.runCmd(args)
	}
	return exec.Command(args[0], args[1:]...).CombinedOutput()
}

// inboxService describes the service that runs exe as an inbox saving into
// out. exe and out may be empty when only the paths are needed.
func (e *env) inboxService(exe, out string) (service, error) {
	home, err := e.homeDir()
	if err != nil {
		return service{}, err
	}
	argv := []string{exe, "receive", "--inbox", "--wait-for-devices", "--yes", "--out", out}
	getenv := e.getenv
	if getenv == nil {
		getenv = os.Getenv
	}
	switch e.osName() {
	case "darwin":
		domain := "gui/" + strconv.Itoa(os.Getuid())
		path := filepath.Join(home, "Library", "LaunchAgents", launchdLabel+".plist")
		log := filepath.Join(home, "Library", "Logs", "beam-inbox.log")
		return service{
			path:    path,
			content: launchdPlist(argv, log),
			log:     log,
			start:   [][]string{{"launchctl", "bootstrap", domain, path}},
			stop:    [][]string{{"launchctl", "bootout", domain + "/" + launchdLabel}},
			status:  []string{"launchctl", "print", domain + "/" + launchdLabel},
		}, nil
	case "linux":
		// The service does not get this shell's XDG_CONFIG_HOME, which says
		// where saved devices and the config file are; pass it on.
		xdg := getenv("XDG_CONFIG_HOME")
		dir := xdg
		if dir == "" {
			dir = filepath.Join(home, ".config")
		}
		ctl := func(args ...string) []string { return append([]string{"systemctl", "--user"}, args...) }
		return service{
			path:    filepath.Join(dir, "systemd", "user", systemdUnit),
			content: systemdService(argv, xdg),
			log:     "journalctl --user -u " + systemdUnit,
			start:   [][]string{ctl("daemon-reload"), ctl("enable", systemdUnit), ctl("restart", systemdUnit)},
			stop:    [][]string{ctl("disable", "--now", systemdUnit)},
			status:  ctl("is-active", systemdUnit),
		}, nil
	}
	return service{}, inputf("inbox: running in the background is not supported on %s yet; run 'beam inbox' in a terminal or your own service manager", e.osName())
}

func (e *env) inboxInstall(args []string) error {
	fs := e.newFlagSet("inbox install")
	var o inboxInstallOpts
	o.register(fs)
	rest, err := parseInterspersed(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		printCommandUsage(e.stderr, installSpec, specFlags(installSpec))
		return errHelpShown
	}
	if err != nil {
		return err
	}
	if len(rest) > 0 {
		return usagef("inbox install: unexpected argument %q", rest[0])
	}
	if _, err := e.inboxService("", ""); err != nil {
		return err // unsupported here: say so before anything else
	}
	store, err := e.loadDevices()
	if err != nil {
		return err
	}
	devs := store.List()
	if len(devs) == 0 {
		return inputf("inbox install: no saved devices yet; pair one with 'beam pair' first")
	}
	out := o.out
	if out == "" {
		home, err := e.homeDir()
		if err != nil {
			return err
		}
		// macOS keeps background programs out of Downloads (and Documents,
		// Desktop) unless they are granted access, with no one to ask.
		out = filepath.Join(home, "Downloads")
		if e.osName() == "darwin" {
			out = filepath.Join(home, "Beam")
		}
	}
	if out, err = filepath.Abs(out); err != nil {
		return err
	}
	if info, err := os.Stat(out); err == nil && !info.IsDir() {
		return inputf("inbox install: %s is not a folder", out)
	}
	exe, err := e.executablePath()
	if err != nil {
		return err
	}
	svc, err := e.inboxService(exe, out)
	if err != nil {
		return err
	}

	// A reinstall replaces the running inbox. launchd unloads a job
	// asynchronously, so wait until it is gone before loading the new one.
	for _, c := range svc.stop {
		_, _ = e.runCommand(c)
	}
	if e.osName() == "darwin" {
		for i := 0; i < 50; i++ {
			if _, err := e.runCommand(svc.status); err != nil {
				break // not loaded any more
			}
			time.Sleep(100 * time.Millisecond)
		}
	}
	if err := os.MkdirAll(filepath.Dir(svc.path), 0o755); err != nil {
		return err
	}
	if err := os.WriteFile(svc.path, svc.content, 0o644); err != nil {
		return err
	}
	for _, c := range svc.start {
		var output []byte
		var err error
		for try := 0; try < 3; try++ {
			if output, err = e.runCommand(c); err == nil {
				break
			}
			time.Sleep(500 * time.Millisecond)
		}
		if err != nil {
			return fmt.Errorf("inbox install: %s failed: %v %s (try 'beam inbox install' again)", strings.Join(c, " "), err, strings.TrimSpace(string(output)))
		}
	}
	fmt.Fprintf(e.stderr, "Installed the background inbox. Whenever you are logged in, files that %s send\nare saved to %s without asking.\n\nLog: %s\nStop it with 'beam inbox uninstall'.\n",
		deviceNames(devs), out, svc.log)
	if e.osName() == "linux" {
		fmt.Fprintln(e.stderr, "To keep it running after you log out: loginctl enable-linger")
	}
	e.warnUnseenEnv()
	return nil
}

// warnUnseenEnv warns about BEAM_ settings in this shell, which the
// background inbox will not see.
func (e *env) warnUnseenEnv() {
	getenv := e.getenv
	if getenv == nil {
		getenv = os.Getenv
	}
	var set []string
	for _, name := range []string{netconfig.EnvServer, netconfig.EnvSTUN, netconfig.EnvNoSTUN, netconfig.EnvTURN,
		netconfig.EnvTURNUsername, netconfig.EnvTURNPassword, netconfig.EnvRelayOnly, netconfig.EnvConfig} {
		if getenv(name) != "" {
			set = append(set, name)
		}
	}
	if len(set) > 0 {
		fmt.Fprintf(e.stderr, "\nwarning: the background inbox does not see %s from this shell; put those settings\nin the config file instead ('beam config' shows where).\n", strings.Join(set, ", "))
	}
}

func (e *env) inboxUninstall(args []string) error {
	if len(args) > 0 {
		if isHelp(args[0]) {
			fmt.Fprintln(e.stderr, "Usage: beam inbox uninstall\n\nStop the background inbox and remove it. It takes no flags.")
			return errHelpShown
		}
		return usagef("inbox uninstall: unexpected argument %q", args[0])
	}
	svc, err := e.inboxService("", "")
	if err != nil {
		return err
	}
	if _, err := os.Stat(svc.path); errors.Is(err, fs.ErrNotExist) {
		fmt.Fprintln(e.stderr, "The background inbox is not installed.")
		return nil
	}
	for _, c := range svc.stop {
		_, _ = e.runCommand(c) // it may not be running
	}
	if err := os.Remove(svc.path); err != nil {
		return err
	}
	if e.osName() == "linux" {
		_, _ = e.runCommand([]string{"systemctl", "--user", "daemon-reload"})
	}
	fmt.Fprintln(e.stderr, "Removed the background inbox.")
	return nil
}

func (e *env) inboxStatus(args []string) error {
	if len(args) > 0 {
		if isHelp(args[0]) {
			fmt.Fprintln(e.stderr, "Usage: beam inbox status\n\nShow whether the background inbox is installed and running, and where it saves. It takes no flags.")
			return errHelpShown
		}
		return usagef("inbox status: unexpected argument %q", args[0])
	}
	svc, err := e.inboxService("", "")
	if err != nil {
		return err
	}
	content, err := os.ReadFile(svc.path)
	if errors.Is(err, fs.ErrNotExist) {
		fmt.Fprintln(e.stdout, "Background inbox: not installed ('beam inbox install' sets it up)")
		return nil
	}
	if err != nil {
		return err
	}
	output, err := e.runCommand(svc.status)
	state := "installed, not running"
	switch {
	case e.osName() == "darwin" && err == nil && bytes.Contains(output, []byte("state = running")):
		state = "running"
	case e.osName() == "darwin" && err == nil:
		state = "installed, waiting to restart"
	case e.osName() == "linux" && strings.TrimSpace(string(output)) == "active":
		state = "running"
	}
	fmt.Fprintf(e.stdout, "Background inbox: %s\nSaves to: %s\nService: %s\nLog: %s\n", state, savedOut(e.osName(), content), svc.path, svc.log)
	return nil
}

// savedOut finds the --out folder in an installed service file.
func savedOut(goos string, content []byte) string {
	var args []string
	if goos == "darwin" {
		args = plistStrings(content)
	} else {
		for _, line := range strings.Split(string(content), "\n") {
			if rest, ok := strings.CutPrefix(line, "ExecStart="); ok {
				args = systemdArgs(rest)
			}
		}
	}
	for i, a := range args {
		if a == "--out" && i+1 < len(args) {
			return args[i+1]
		}
	}
	return "unknown"
}

// plistStrings returns the text of every <string> element, in order.
func plistStrings(content []byte) []string {
	var out []string
	d := xml.NewDecoder(bytes.NewReader(content))
	d.Strict = false
	in := false
	for {
		tok, err := d.Token()
		if err != nil {
			return out
		}
		switch t := tok.(type) {
		case xml.StartElement:
			in = t.Name.Local == "string"
			if in {
				out = append(out, "")
			}
		case xml.EndElement:
			in = false
		case xml.CharData:
			if in {
				out[len(out)-1] += string(t)
			}
		}
	}
}

// systemdArgs splits an ExecStart line written by systemdQuote.
func systemdArgs(line string) []string {
	var out []string
	for {
		line = strings.TrimLeft(line, " ")
		if !strings.HasPrefix(line, `"`) {
			return out
		}
		var b strings.Builder
		i := 1
		for ; i < len(line) && line[i] != '"'; i++ {
			switch {
			case line[i] == '\\' && i+1 < len(line):
				i++
				if line[i] == 'n' {
					b.WriteByte('\n')
				} else {
					b.WriteByte(line[i])
				}
			case (line[i] == '%' || line[i] == '$') && i+1 < len(line) && line[i+1] == line[i]:
				b.WriteByte(line[i])
				i++
			default:
				b.WriteByte(line[i])
			}
		}
		out = append(out, b.String())
		if i >= len(line) {
			return out
		}
		line = line[i+1:]
	}
}

// executablePath is the beam the service runs. A 'go run' build lives in a
// temporary folder that will be gone, so it is refused.
func (e *env) executablePath() (string, error) {
	if e.executable != "" {
		return e.executable, nil
	}
	exe, err := os.Executable()
	if err != nil {
		return "", err
	}
	if strings.Contains(exe, string(filepath.Separator)+"go-build") {
		return "", inputf("inbox install: this beam was started with 'go run'; install it first (go install, or a release)")
	}
	// Prefer the beam on PATH if it is this one: package managers link a
	// stable name there to a versioned folder that an upgrade removes.
	if onPath, err := exec.LookPath("beam"); err == nil {
		if abs, err := filepath.Abs(onPath); err == nil && sameFile(abs, exe) {
			return abs, nil
		}
	}
	return exe, nil
}

func sameFile(a, b string) bool {
	ia, err := os.Stat(a)
	if err != nil {
		return false
	}
	ib, err := os.Stat(b)
	return err == nil && os.SameFile(ia, ib)
}

func launchdPlist(argv []string, log string) []byte {
	var b bytes.Buffer
	b.WriteString(`<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
	<key>Label</key>
	<string>` + launchdLabel + `</string>
	<key>ProgramArguments</key>
	<array>
`)
	for _, a := range argv {
		b.WriteString("\t\t<string>")
		_ = xml.EscapeText(&b, []byte(a))
		b.WriteString("</string>\n")
	}
	b.WriteString(`	</array>
	<key>RunAtLoad</key>
	<true/>
	<key>KeepAlive</key>
	<dict>
		<key>SuccessfulExit</key>
		<false/>
	</dict>
	<key>ThrottleInterval</key>
	<integer>60</integer>
	<key>StandardOutPath</key>
	<string>`)
	_ = xml.EscapeText(&b, []byte(log))
	b.WriteString(`</string>
	<key>StandardErrorPath</key>
	<string>`)
	_ = xml.EscapeText(&b, []byte(log))
	b.WriteString(`</string>
</dict>
</plist>
`)
	return b.Bytes()
}

func systemdService(argv []string, xdgConfig string) []byte {
	quoted := make([]string, len(argv))
	for i, a := range argv {
		quoted[i] = systemdQuote(a)
	}
	env := ""
	if xdgConfig != "" {
		// Environment= expands % specifiers but not $.
		r := strings.NewReplacer(`\`, `\\`, `"`, `\"`, "%", "%%")
		env = `Environment="XDG_CONFIG_HOME=` + r.Replace(xdgConfig) + "\"\n"
	}
	// No network ordering: a user unit cannot wait for the system's
	// network-online.target, and the inbox retries until it can connect.
	return []byte(`[Unit]
Description=Beam inbox: receive files from paired computers

[Service]
` + env + `ExecStart=` + strings.Join(quoted, " ") + `
Restart=on-failure
RestartSec=60
# Stopping it (SIGTERM) ends Beam with status 130, like Ctrl-C.
SuccessExitStatus=130

[Install]
WantedBy=default.target
`)
}

// systemdQuote quotes one ExecStart argument: double quotes with
// backslash escapes, and % and $ doubled so systemd does not expand them.
func systemdQuote(s string) string {
	r := strings.NewReplacer(`\`, `\\`, `"`, `\"`, "%", "%%", "$", "$$", "\n", `\n`)
	return `"` + r.Replace(s) + `"`
}
