// Command beam sends files directly between two computers over WebRTC.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"runtime/debug"
	"strings"
	"syscall"
	"time"

	"github.com/afsan7/beam/internal/lineinput"
	"github.com/afsan7/beam/internal/netconfig"
	"github.com/afsan7/beam/internal/protocol"
	"github.com/afsan7/beam/internal/signaling/manual"
	"github.com/afsan7/beam/internal/transfer"
	"github.com/afsan7/beam/internal/ui"
	"golang.org/x/term"
)

// version is set at build time with -ldflags "-X main.version=v1.2.3".
var version string

// Exit codes.
const (
	exitOK          = 0
	exitFailure     = 1
	exitUsage       = 2
	exitDeclined    = 3
	exitInterrupted = 130
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	go func() {
		<-ctx.Done()
		stop() // a second interrupt terminates immediately
	}()
	env := &env{
		stdin:  os.Stdin,
		stdout: os.Stdout,
		stderr: os.Stderr,
		tty:    term.IsTerminal(int(os.Stderr.Fd())),
	}
	code := env.run(ctx, os.Args[1:])
	stop()
	os.Exit(code)
}

// env holds the process's streams so the CLI can be tested in-process.
type env struct {
	stdin          io.Reader
	stdout, stderr io.Writer
	tty            bool
	// newPeer overrides network configuration (tests use loopback).
	newPeer transfer.PeerFactory
	// getenv reads the environment; nil means os.Getenv.
	getenv func(string) string
	// turnConfigured records whether a TURN relay was set, for the hint
	// shown when a connection cannot be made.
	turnConfigured bool
}

// errUsageShown exits with the usage status after usage was already printed.
var errUsageShown = errors.New("usage shown")

type usageError struct{ msg string }

func (e usageError) Error() string { return e.msg }

func usagef(format string, args ...any) error { return usageError{fmt.Sprintf(format, args...)} }

func (e *env) run(ctx context.Context, args []string) int {
	err := e.dispatch(ctx, args)
	if err == nil {
		return exitOK
	}
	// Messages can contain local file names; never let one drive the terminal.
	msg := protocol.SanitizeText(err.Error())
	var uerr usageError
	switch {
	case errors.Is(err, flag.ErrHelp):
		return exitOK
	case errors.Is(err, errUsageShown):
		return exitUsage
	case errors.As(err, &uerr):
		fmt.Fprintf(e.stderr, "beam: %s\nRun 'beam help' for usage.\n", msg)
		return exitUsage
	case errors.Is(err, context.Canceled) && ctx.Err() != nil:
		fmt.Fprintln(e.stderr, "beam: interrupted")
		return exitInterrupted
	case errors.Is(err, transfer.ErrRejected):
		fmt.Fprintf(e.stderr, "beam: %s\n", msg)
		return exitDeclined
	default:
		fmt.Fprintf(e.stderr, "beam: %s\n", msg)
		if (errors.Is(err, transfer.ErrConnectTimeout) || errors.Is(err, transfer.ErrReplyTimeout)) && !e.turnConfigured {
			fmt.Fprint(e.stderr, connectHint)
		}
		return exitFailure
	}
}

const connectHint = `hint: if the two machines cannot reach each other directly (strict firewalls,
      some mobile or corporate networks), give either side a TURN relay with
      --turn and --turn-user, or in the config file. 'beam config' shows the
      settings in use.
`

func (e *env) dispatch(ctx context.Context, args []string) error {
	if len(args) == 0 {
		printUsage(e.stderr)
		return errUsageShown
	}
	switch args[0] {
	case "help", "-h", "--help":
		printUsage(e.stdout)
		return nil
	case "version", "--version", "-v":
		fmt.Fprintf(e.stdout, "beam %s (protocol %d)\n", versionString(), protocol.Version)
		return nil
	case "send":
		return e.send(ctx, args[1:])
	case "receive", "recv":
		return e.receive(ctx, args[1:])
	case "config":
		return e.config(args[1:])
	}
	return usagef("unknown command %q", args[0])
}

func versionString() string {
	if version != "" {
		return version
	}
	if info, ok := debug.ReadBuildInfo(); ok && info.Main.Version != "" && info.Main.Version != "(devel)" {
		return info.Main.Version
	}
	return "dev"
}

// common holds flags shared by send and receive.
type common struct {
	json           bool
	quiet          bool
	connectTimeout time.Duration
	idleTimeout    time.Duration
	net            netFlags
}

// netFlags are the network settings of every command that connects.
type netFlags struct {
	fs        *flag.FlagSet
	config    string
	stun      stringList
	noSTUN    bool
	turn      stringList
	turnUser  string
	relayOnly bool
}

func (n *netFlags) register(fs *flag.FlagSet) {
	n.fs = fs
	fs.StringVar(&n.config, "config", "", "config file (default "+defaultConfigPath()+")")
	fs.Var(&n.stun, "stun", "STUN server URL (repeatable; default "+netconfig.DefaultSTUN+")")
	fs.BoolVar(&n.noSTUN, "no-stun", false, "use no STUN server (local network only, unless a TURN relay is set)")
	fs.Var(&n.turn, "turn", "TURN relay URL such as turn:turn.example.com:3478 (repeatable)")
	fs.StringVar(&n.turnUser, "turn-user", "", "username for --turn relays; the password comes from "+netconfig.EnvTURNPassword)
	fs.BoolVar(&n.relayOnly, "relay-only", false, "send everything through the TURN relay, never directly")
}

// overrides returns only the flags that were actually given.
func (n *netFlags) overrides() netconfig.Overrides {
	set := map[string]bool{}
	n.fs.Visit(func(f *flag.Flag) { set[f.Name] = true })
	o := netconfig.Overrides{ConfigPath: n.config, STUN: n.stun, TURN: n.turn, TURNUser: n.turnUser}
	if set["no-stun"] {
		o.NoSTUN = &n.noSTUN
	}
	if set["relay-only"] {
		o.RelayOnly = &n.relayOnly
	}
	return o
}

func defaultConfigPath() string {
	p, err := netconfig.DefaultPath()
	if err != nil {
		return "none on this system"
	}
	return p
}

type stringList []string

func (s *stringList) String() string     { return strings.Join(*s, ",") }
func (s *stringList) Set(v string) error { *s = append(*s, v); return nil }

func (c *common) register(fs *flag.FlagSet) {
	fs.BoolVar(&c.json, "json", false, "write newline-delimited JSON events to stdout")
	fs.BoolVar(&c.quiet, "quiet", false, "print only errors")
	fs.BoolVar(&c.quiet, "q", false, "shorthand for --quiet")
	c.net.register(fs)
	fs.DurationVar(&c.connectTimeout, "connect-timeout", transfer.DefaultConnectTimeout, "how long to wait for the connection after the codes are exchanged")
	fs.DurationVar(&c.idleTimeout, "idle-timeout", transfer.DefaultIdleTimeout, "fail if no data moves for this long")
}

func (c *common) mode(tty bool) ui.Mode {
	switch {
	case c.json:
		return ui.JSON
	case c.quiet:
		return ui.Quiet
	case tty:
		return ui.Live
	}
	return ui.Plain
}

// loadNetwork resolves the network settings from flags, the environment, and
// the config file, and prints any warnings.
func (e *env) loadNetwork(n *netFlags) (netconfig.Loaded, error) {
	getenv := e.getenv
	if getenv == nil {
		getenv = os.Getenv
	}
	l, err := netconfig.Load(n.overrides(), getenv)
	if errors.Is(err, netconfig.ErrInvalid) {
		return l, usageError{err.Error()}
	}
	if err != nil {
		return l, err
	}
	// Shown even with --quiet: they can be about an exposed password.
	for _, w := range l.Warnings {
		fmt.Fprintf(e.stderr, "warning: %s\n", protocol.SanitizeText(w))
	}
	e.turnConfigured = len(l.TURN) > 0
	return l, nil
}

func (e *env) options(c *common, rep transfer.Reporter, sig transfer.Signaler) (transfer.Options, error) {
	newPeer := e.newPeer
	if newPeer == nil {
		l, err := e.loadNetwork(&c.net)
		if err != nil {
			return transfer.Options{}, err
		}
		newPeer = l.PeerFactory()
	}
	return transfer.Options{
		NewPeer:        newPeer,
		Signaler:       sig,
		Reporter:       rep,
		ConnectTimeout: c.connectTimeout,
		IdleTimeout:    c.idleTimeout,
	}, nil
}

// config prints the network settings send and receive would use.
func (e *env) config(args []string) error {
	fs := flag.NewFlagSet("config", flag.ContinueOnError)
	fs.SetOutput(e.stderr)
	var n netFlags
	n.register(fs)
	fs.Usage = func() {
		printCommandUsage(fs, "config [flags]", "Show the network settings send and receive would use, combining flags, environment variables, and the config file.")
	}
	rest, err := parseInterspersed(fs, args)
	if err != nil {
		return err
	}
	if len(rest) > 0 {
		return usagef("config: unexpected argument %q", rest[0])
	}
	l, err := e.loadNetwork(&n)
	if err != nil {
		return err
	}
	for _, line := range l.Describe() {
		fmt.Fprintln(e.stdout, protocol.SanitizeText(line))
	}
	if !l.FileFound {
		fmt.Fprint(e.stdout, configExample)
	}
	return nil
}

const configExample = `
To keep settings, create that file, for example:
  {
    "stun": ["stun:stun.l.google.com:19302"],
    "turn": [{"url": "turn:turn.example.com:3478", "username": "you", "password": "secret"}],
    "relay_only": false
  }
`

func (e *env) signaler(c *common, in *lineinput.Reader, rep ui.Reporter, peer string) *manual.Signaler {
	sig := &manual.Signaler{Input: in, Out: e.stdout, Prompt: e.stderr, Peer: peer}
	if c.quiet {
		sig.Prompt = io.Discard
	}
	if c.json {
		kind := "offer"
		if peer == "sender" {
			kind = "reply"
		}
		sig.Emit = func(encoded string) error { return rep.Signal(kind, encoded) }
	}
	return sig
}

func (e *env) send(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("send", flag.ContinueOnError)
	fs.SetOutput(e.stderr)
	var c common
	c.register(fs)
	lanes := fs.Int("parallel", transfer.DefaultLanes, fmt.Sprintf("parallel connections to use (1-%d)", protocol.MaxLanes))
	fs.Usage = func() {
		printCommandUsage(fs, "send [flags] <file or folder>...", "Send files and folders. Prints an offer for the receiver, then waits for its reply.\nSymbolic links and special files inside folders are skipped.")
	}
	paths, err := parseInterspersed(fs, args)
	if err != nil {
		return err
	}
	if len(paths) == 0 {
		return usagef("send: no files or folders given")
	}
	if *lanes < 1 || *lanes > protocol.MaxLanes {
		return usagef("send: --parallel must be between 1 and %d", protocol.MaxLanes)
	}
	plan, err := transfer.PlanPaths(paths)
	if err != nil {
		return usagef("send: %v", err)
	}
	if len(plan.Skipped) > 0 && !c.quiet {
		fmt.Fprintf(e.stderr, "Skipping %s:\n", ui.Plural(len(plan.Skipped), "item"))
		for i, s := range plan.Skipped {
			if i == maxListed {
				fmt.Fprintf(e.stderr, "  … and %d more\n", len(plan.Skipped)-i)
				break
			}
			fmt.Fprintf(e.stderr, "  %s\n", s)
		}
	}

	rep := ui.New(c.mode(e.tty), e.stdout, e.stderr, true)
	in := lineinput.New(e.stdin)
	opts, err := e.options(&c, rep, e.signaler(&c, in, rep, "receiver"))
	if err != nil {
		return err
	}
	sender := transfer.NewSender(plan, transfer.SenderOptions{Options: opts, Lanes: *lanes})
	res, err := sender.Run(ctx)
	rep.Finish(res, err)
	return err
}

func (e *env) receive(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("receive", flag.ContinueOnError)
	fs.SetOutput(e.stderr)
	var c common
	c.register(fs)
	out := fs.String("out", ".", "directory to save files in")
	fs.StringVar(out, "o", ".", "shorthand for --out")
	yes := fs.Bool("yes", false, "accept the transfer without asking")
	fs.BoolVar(yes, "y", false, "shorthand for --yes")
	fs.Usage = func() {
		printCommandUsage(fs, "receive [flags]", "Receive files. Reads the sender's offer, prints a reply for the sender, and asks before saving anything.")
	}
	rest, err := parseInterspersed(fs, args)
	if err != nil {
		return err
	}
	if len(rest) > 0 {
		return usagef("receive: unexpected argument %q", rest[0])
	}
	if *out == "" {
		return usagef("receive: --out cannot be empty")
	}
	if info, err := os.Stat(*out); err == nil && !info.IsDir() {
		return usagef("receive: %s is not a directory", *out)
	}

	rep := ui.New(c.mode(e.tty), e.stdout, e.stderr, false)
	in := lineinput.New(e.stdin)
	confirm := func(ctx context.Context, m protocol.Manifest) (bool, error) {
		if *yes {
			return true, nil
		}
		return askConsent(ctx, e.stderr, in, m)
	}
	opts, err := e.options(&c, rep, e.signaler(&c, in, rep, "sender"))
	if err != nil {
		return err
	}
	receiver := transfer.NewReceiver(transfer.ReceiverOptions{Options: opts, Dir: *out, Confirm: confirm})
	res, err := receiver.Run(ctx)
	rep.Finish(res, err)
	return err
}

// maxListed bounds how many manifest entries the consent prompt lists.
const maxListed = 10

func askConsent(ctx context.Context, w io.Writer, in *lineinput.Reader, m protocol.Manifest) (bool, error) {
	fmt.Fprintf(w, "\nIncoming: %s\n", ui.Summary(m))
	items := ui.Items(m)
	for i, it := range items {
		if i == maxListed {
			fmt.Fprintf(w, "  … and %d more\n", len(items)-i)
			break
		}
		name, detail := protocol.SanitizeText(it.Name), ui.FormatBytes(it.Bytes)
		if it.Dir {
			name += "/"
			detail = ui.Plural(it.Files, "file") + ", " + detail
		}
		fmt.Fprintf(w, "  %-32s %20s\n", name, detail)
	}
	// An explicit answer is required: an empty line is usually a stray Enter
	// left over from pasting the offer, not a decision.
	for {
		fmt.Fprint(w, "Accept? [y/n]: ")
		line, err := in.ReadLine(ctx)
		if err != nil {
			if errors.Is(err, io.EOF) {
				fmt.Fprintln(w)
				return false, nil
			}
			return false, err
		}
		switch strings.ToLower(strings.TrimSpace(line)) {
		case "y", "yes":
			return true, nil
		case "n", "no":
			return false, nil
		}
	}
}

// parseInterspersed parses flags that may appear before, between, or after
// positional arguments. Everything after "--" is positional.
func parseInterspersed(fs *flag.FlagSet, args []string) ([]string, error) {
	var positional []string
	for len(args) > 0 {
		if err := fs.Parse(args); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				return nil, err
			}
			return nil, usageError{err.Error()}
		}
		rest := fs.Args()
		// Parse consumes a "--" terminator; everything after it is positional.
		if consumed := len(args) - len(rest); consumed > 0 && args[consumed-1] == "--" {
			return append(positional, rest...), nil
		}
		if len(rest) == 0 {
			break
		}
		positional = append(positional, rest[0])
		args = rest[1:]
	}
	return positional, nil
}

func printUsage(w io.Writer) {
	fmt.Fprint(w, `beam sends files directly between two computers.

Usage:
  beam send [flags] <path>...    send files and folders
  beam receive [flags]           receive files into the current directory
  beam config                    show the network settings in use
  beam version                   print the version
  beam help                      show this help

The sender prints an offer; paste it into the receiver. The receiver prints a
reply; paste it back into the sender. Files move peer-to-peer, encrypted, and
are checked with SHA-256 before they are saved. Existing files are never
overwritten.

Networks: Beam asks a public STUN server for each side's address. If the
machines cannot reach each other directly, give either side a TURN relay:
--turn and --turn-user, with the password in BEAM_TURN_PASSWORD, or the config
file that 'beam config' shows. Flags beat environment variables, which beat
the config file.

Run 'beam send -h' or 'beam receive -h' for flags.
`)
}

func printCommandUsage(fs *flag.FlagSet, usage, desc string) {
	w := fs.Output()
	fmt.Fprintf(w, "Usage: beam %s\n\n%s\n\nFlags:\n", usage, desc)
	fs.PrintDefaults()
}
