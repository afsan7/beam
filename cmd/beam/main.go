// Command beam sends files directly between two computers over WebRTC.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"os"
	"os/signal"
	"regexp"
	"runtime/debug"
	"strings"
	"syscall"
	"time"

	"github.com/afsan7/beam/internal/devices"
	"github.com/afsan7/beam/internal/lineinput"
	"github.com/afsan7/beam/internal/netconfig"
	"github.com/afsan7/beam/internal/protocol"
	"github.com/afsan7/beam/internal/signaling/lan"
	"github.com/afsan7/beam/internal/signaling/manual"
	"github.com/afsan7/beam/internal/signaling/rendezvous"
	"github.com/afsan7/beam/internal/transfer"
	"github.com/afsan7/beam/internal/ui"
	"github.com/pion/webrtc/v4"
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
		stdin:     os.Stdin,
		stdout:    os.Stdout,
		stderr:    os.Stderr,
		tty:       term.IsTerminal(int(os.Stderr.Fd())),
		stdoutTTY: term.IsTerminal(int(os.Stdout.Fd())),
	}
	code := env.run(ctx, os.Args[1:])
	stop()
	os.Exit(code)
}

// env holds the process's streams so the CLI can be tested in-process.
type env struct {
	stdin          io.Reader
	stdout, stderr io.Writer
	// tty is set when stderr is a terminal, stdoutTTY when stdout is.
	tty, stdoutTTY bool
	// newPeer overrides network configuration (tests use loopback).
	newPeer transfer.PeerFactory
	// getenv reads the environment; nil means os.Getenv.
	getenv func(string) string
	// turnConfigured records whether a TURN relay was set, for the hint
	// shown when a connection cannot be made.
	turnConfigured bool
	// lan configures local-network discovery (tests use loopback).
	lan lan.Options
	// devices overrides the directory of saved devices (tests).
	devices string
	// For the background inbox (tests): the home folder, the operating
	// system, the beam to run, and a stand-in for running launchctl or
	// systemctl.
	home, goos, executable string
	runCmd                 func(args []string) ([]byte, error)
}

// errUsageShown exits with the usage status after usage was already printed;
// errHelpShown exits successfully after help was printed.
var (
	errUsageShown = errors.New("usage shown")
	errHelpShown  = errors.New("help shown")
)

// usageError is a mistake on the command line (exit status 2). Input
// mistakes, such as a missing file or a mistyped code, get no usage hint.
type usageError struct {
	msg   string
	input bool
}

func (e usageError) Error() string { return e.msg }

func usagef(format string, args ...any) error { return usageError{msg: fmt.Sprintf(format, args...)} }

func inputf(format string, args ...any) error {
	return usageError{msg: fmt.Sprintf(format, args...), input: true}
}

func (e *env) run(ctx context.Context, args []string) int {
	if len(args) > 0 && args[0] == "recv" {
		args = append([]string{"receive"}, args[1:]...) // the short alias
	}
	err := e.dispatch(ctx, args)
	if err == nil {
		return exitOK
	}
	// Messages can contain local file names; never let one drive the terminal.
	msg := protocol.SanitizeText(err.Error())
	var uerr usageError
	switch {
	case errors.Is(err, flag.ErrHelp):
		if s, ok := findSpec(args[0]); ok {
			printCommandUsage(e.stderr, s, specFlags(s))
		}
		return exitOK
	case errors.Is(err, errUsageShown):
		return exitUsage
	case errors.Is(err, errHelpShown):
		return exitOK
	case errors.As(err, &uerr):
		fmt.Fprintf(e.stderr, "beam: %s\n", msg)
		if !uerr.input {
			hint := "beam help"
			if s, ok := findSpec(args[0]); ok && !s.hidden && s.name != "help" {
				hint = "beam " + s.name + " -h"
			}
			fmt.Fprintf(e.stderr, "Run '%s' for usage.\n", hint)
		}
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
		if len(args) > 1 {
			s, ok := findSpec(args[1])
			if !ok || s.hidden {
				return usagef("help: unknown command %q", args[1])
			}
			printCommandUsage(e.stdout, s, specFlags(s))
			return nil
		}
		printUsage(e.stdout)
		return nil
	case "version", "--version", "-v":
		fmt.Fprintf(e.stdout, "beam %s (protocol %d)\n", versionString(), protocol.Version)
		return nil
	case "send":
		return e.send(ctx, args[1:])
	case "receive":
		return e.receive(ctx, args[1:])
	case "server":
		return e.server(ctx, args[1:])
	case "config":
		return e.config(args[1:])
	case "pair":
		return e.pair(ctx, args[1:])
	case "devices":
		return e.devicesCmd(args[1:])
	case "inbox":
		return e.inbox(ctx, args[1:])
	case "completion":
		return e.completion(args[1:])
	case "__complete":
		return e.complete(args[1:])
	case "man":
		return e.man(args[1:])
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
	manual         bool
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
	server    string
}

func (n *netFlags) register(fs *flag.FlagSet) {
	n.fs = fs
	fs.StringVar(&n.config, "config", "", "config `file` (default "+defaultConfigPath()+")")
	fs.Var(&n.stun, "stun", "STUN server `url` (repeatable; default "+netconfig.DefaultSTUN+")")
	fs.BoolVar(&n.noSTUN, "no-stun", false, "use no STUN server (local network only, unless a TURN relay is set)")
	fs.Var(&n.turn, "turn", "TURN relay `url` such as turn:turn.example.com:3478 (repeatable)")
	fs.StringVar(&n.turnUser, "turn-user", "", "`user` name for --turn relays; the password comes from "+netconfig.EnvTURNPassword)
	fs.BoolVar(&n.relayOnly, "relay-only", false, "send everything through the TURN relay, never directly")
	fs.StringVar(&n.server, "server", "", "pairing server `address`, so codes work across networks (or "+netconfig.EnvServer+")")
}

// overrides returns only the flags that were actually given.
func (n *netFlags) overrides() netconfig.Overrides {
	set := map[string]bool{}
	n.fs.Visit(func(f *flag.Flag) { set[f.Name] = true })
	o := netconfig.Overrides{ConfigPath: n.config, STUN: n.stun, TURN: n.turn, TURNUser: n.turnUser, Server: n.server}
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

// registerManual adds --manual, for the commands that can copy and paste.
func (c *common) registerManual(fs *flag.FlagSet) {
	fs.BoolVar(&c.manual, "manual", false, "copy and paste connection details instead of using a short code")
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
		return l, inputf("%v", err)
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

func (e *env) options(c *common, l netconfig.Loaded, rep transfer.Reporter, sig transfer.Signaler) transfer.Options {
	newPeer := e.newPeer
	if newPeer == nil {
		newPeer = l.PeerFactory()
	}
	return transfer.Options{
		NewPeer:        newPeer,
		Signaler:       sig,
		Reporter:       rep,
		ConnectTimeout: c.connectTimeout,
		IdleTimeout:    c.idleTimeout,
	}
}

// pairing reports whether to use the pairing server (rather than the local
// network or copy and paste), checking its address.
func pairing(c *common, l netconfig.Loaded) (bool, error) {
	if l.Server == "" || c.manual {
		return false, nil
	}
	if _, err := rendezvous.ServerURL(l.Server); err != nil {
		return false, inputf("%v", err)
	}
	return true, nil
}

// Pairing codes trickle ICE candidates; copy and paste cannot.
var (
	_ transfer.Trickler = (*rendezvous.Host)(nil)
	_ transfer.Trickler = (*rendezvous.Channel)(nil)
)

// openCode opens a pairing code, allowing timeout to reach the server.
func openCode(ctx context.Context, server string, timeout time.Duration) (*rendezvous.Host, error) {
	dctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	host, err := rendezvous.Open(dctx, server)
	return host, pairingError(ctx, dctx, err, timeout)
}

// joinCode joins a pairing code, allowing timeout (at least minJoin) for the
// whole pairing, which includes the sender preparing its first message.
func joinCode(ctx context.Context, server, code string, timeout time.Duration) (*rendezvous.Channel, error) {
	timeout = max(timeout, minJoin)
	dctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	ch, err := rendezvous.Join(dctx, server, code)
	if timedOut(ctx, dctx, err) {
		return nil, fmt.Errorf("pairing with the sender did not complete within %s", timeout)
	}
	return ch, err
}

// minJoin covers the sender's address gathering, which can take up to 10s.
const minJoin = 20 * time.Second

// pairingError names a timeout reaching the pairing server, leaving
// interrupts and other errors as they are.
func pairingError(ctx, dctx context.Context, err error, timeout time.Duration) error {
	if timedOut(ctx, dctx, err) {
		return fmt.Errorf("the pairing server did not answer within %s", timeout)
	}
	return err
}

func timedOut(ctx, dctx context.Context, err error) bool {
	return err != nil && ctx.Err() == nil && errors.Is(dctx.Err(), context.DeadlineExceeded)
}

// checkTimeouts rejects timeouts that are not positive.
func (c *common) checkTimeouts() error {
	if c.connectTimeout <= 0 || c.idleTimeout <= 0 {
		return usagef("--connect-timeout and --idle-timeout must be positive")
	}
	return nil
}

// showCode prints a pairing code for the other computer to use with 'beam
// cmd CODE': instructions (and with qr, a QR code of the command) on stderr,
// and the code alone on stdout for scripts, or as a JSON event. When stdout
// is the same terminal, the bare code would only repeat the instructions.
func (e *env) showCode(c *common, jsonCode func(string) error, cmd, code, server string, qr bool) error {
	if c.json {
		return jsonCode(code)
	}
	if !c.quiet {
		line := "beam " + cmd + " " + code
		fmt.Fprintf(e.stderr, "On the other computer, run:\n\n    %s\n\n(%s; the code works once)\n", line, codeHint(server))
		if qr {
			if err := writeQR(e.stderr, line, e.tty); err != nil {
				return err
			}
		}
		if e.tty && e.stdoutTTY {
			return nil // the instructions on the same screen show it
		}
	}
	_, err := fmt.Fprintln(e.stdout, code)
	return err
}

// server runs a pairing server until interrupted.
type serverOpts struct {
	listen, cert, key string
	wait              time.Duration
	quiet, trustProxy bool
}

func (o *serverOpts) register(fs *flag.FlagSet) {
	fs.StringVar(&o.listen, "listen", ":8080", "`address` to listen on")
	fs.StringVar(&o.cert, "tls-cert", "", "TLS certificate `file` (serve wss:// directly; or put a TLS proxy in front)")
	fs.StringVar(&o.key, "tls-key", "", "TLS key `file`")
	fs.DurationVar(&o.wait, "code-lifetime", 30*time.Minute, "how long a code waits for its receiver")
	fs.BoolVar(&o.quiet, "quiet", false, "do not log pairings")
	fs.BoolVar(&o.trustProxy, "trust-proxy", false, "rate-limit by the X-Forwarded-For address a reverse proxy adds (only behind one)")
}

func (e *env) server(ctx context.Context, args []string) error {
	fs := e.newFlagSet("server")
	var o serverOpts
	o.register(fs)
	listen, cert, key, wait, quiet, trustProxy := &o.listen, &o.cert, &o.key, &o.wait, &o.quiet, &o.trustProxy
	rest, err := parseInterspersed(fs, args)
	if err != nil {
		return err
	}
	if len(rest) > 0 {
		return usagef("server: unexpected argument %q", rest[0])
	}
	if (*cert == "") != (*key == "") {
		return usagef("server: --tls-cert and --tls-key go together")
	}
	if *wait <= 0 {
		return usagef("server: --code-lifetime must be positive")
	}
	opts := rendezvous.ServerOptions{WaitTimeout: *wait, TrustProxy: *trustProxy}
	if !*quiet {
		opts.Logf = func(format string, args ...any) {
			fmt.Fprintf(e.stderr, "%s %s\n", time.Now().Format(time.DateTime), fmt.Sprintf(format, args...))
		}
	}
	ln, err := net.Listen("tcp", *listen)
	if err != nil {
		return err
	}
	// Shutdown does not end WebSocket sessions, so give every request a
	// context that is cancelled when the server stops.
	base, stopSessions := context.WithCancel(context.Background())
	defer stopSessions()
	srv := &http.Server{
		Handler:           rendezvous.NewServer(opts),
		BaseContext:       func(net.Listener) context.Context { return base },
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       30 * time.Second,
	}
	scheme := "ws"
	if *cert != "" {
		scheme = "wss"
	}
	fmt.Fprintf(e.stderr, "Beam pairing server listening on %s\nClients use: --server %s://THIS-HOST:%d\n", ln.Addr(), scheme, ln.Addr().(*net.TCPAddr).Port)
	served := make(chan struct{})
	defer close(served)
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		select {
		case <-ctx.Done():
		case <-served:
			return
		}
		stopSessions()
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdown)
	}()
	if *cert != "" {
		err = srv.ServeTLS(ln, *cert, *key)
	} else {
		err = srv.Serve(ln)
	}
	if errors.Is(err, http.ErrServerClosed) {
		<-stopped  // let in-flight responses finish
		return nil // stopped with Ctrl-C
	}
	return err
}

// config prints the network settings send and receive would use.
func (e *env) config(args []string) error {
	fs := e.newFlagSet("config")
	var n netFlags
	n.register(fs)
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
    "relay_only": false,
    "server": "beam.example.com"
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

type sendOpts struct {
	c     common
	lanes int
	to    string
	qr    bool
}

func (o *sendOpts) register(fs *flag.FlagSet) {
	o.c.register(fs)
	o.c.registerManual(fs)
	fs.IntVar(&o.lanes, "parallel", transfer.DefaultLanes, fmt.Sprintf("use `n` parallel connections (1-%d)", protocol.MaxLanes))
	fs.StringVar(&o.to, "to", "", "send to the saved device `name` (see 'beam pair'), with no code")
	fs.BoolVar(&o.qr, "qr", false, "also show the receive command as a QR code")
}

func (e *env) send(ctx context.Context, args []string) error {
	fs := e.newFlagSet("send")
	var o sendOpts
	o.register(fs)
	c, lanes, to := &o.c, &o.lanes, &o.to
	paths, err := parseInterspersed(fs, args)
	if err != nil {
		return err
	}
	if len(paths) == 0 {
		return usagef("send: no files or folders given")
	}
	if err := c.checkTimeouts(); err != nil {
		return err
	}
	if *lanes < 1 || *lanes > protocol.MaxLanes {
		return usagef("send: --parallel must be between 1 and %d", protocol.MaxLanes)
	}
	if *to != "" && c.manual {
		return usagef("send: --to and --manual do not go together")
	}
	if o.qr && (*to != "" || c.manual || c.json || c.quiet) {
		return usagef("send: --qr draws the code for people, so it does not go with --to, --manual, --json, or --quiet")
	}
	var dev devices.Device
	if *to != "" {
		if dev, err = e.device(*to); err != nil {
			return err
		}
	}
	plan, err := transfer.PlanPaths(paths)
	if err != nil {
		return inputf("send: %s", describePathError(err))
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

	l, err := e.loadNetwork(&c.net)
	if err != nil {
		return err
	}
	usePairing, err := pairing(c, l)
	if err != nil {
		return err
	}
	server := ""
	if usePairing {
		server = l.Server
	}
	rep := ui.New(c.mode(e.tty), e.stdout, e.stderr, true)
	var sig transfer.Signaler
	switch {
	case *to != "":
		ch, err := e.meetTo(ctx, c, server, dev)
		if err != nil {
			rep.Finish(transfer.Result{}, err)
			return err
		}
		defer ch.Close()
		sig = ch
	case c.manual:
		sig = e.signaler(c, lineinput.New(e.stdin), rep, "receiver")
	default:
		host, err := e.openCode(ctx, c, server)
		if err != nil {
			rep.Finish(transfer.Result{}, err)
			return err
		}
		defer host.Close()
		jsonCode := func(code string) error { return rep.Signal("code", code) }
		if err := e.showCode(c, jsonCode, "receive", host.Code(), server, o.qr); err != nil {
			rep.Finish(transfer.Result{}, err)
			return err
		}
		sig = host.Host
	}
	sender := transfer.NewSender(plan, transfer.SenderOptions{Options: e.options(c, l, rep, sig), Lanes: *lanes})
	res, err := sender.Run(ctx)
	rep.Finish(res, err)
	return err
}

type receiveOpts struct {
	c                    common
	out, from            string
	yes, noResume, inbox bool
	waitDevices          bool
}

func (o *receiveOpts) register(fs *flag.FlagSet) {
	o.c.register(fs)
	o.c.registerManual(fs)
	fs.StringVar(&o.out, "out", ".", "`folder` to save files in")
	fs.StringVar(&o.out, "o", ".", "shorthand for --out")
	fs.BoolVar(&o.yes, "yes", false, "accept the transfer without asking")
	fs.BoolVar(&o.yes, "y", false, "shorthand for --yes")
	fs.BoolVar(&o.noResume, "no-resume", false, "start over instead of continuing an interrupted transfer, and keep nothing if this one fails")
	fs.StringVar(&o.from, "from", "", "receive one transfer from the saved device `name` (see 'beam pair'), with no code")
	fs.BoolVar(&o.inbox, "inbox", false, "keep receiving transfers from any saved device until interrupted")
	// For the background inbox, which a service manager would otherwise
	// restart over and over while no device is paired.
	fs.BoolVar(&o.waitDevices, "wait-for-devices", false, "with --inbox, wait for a device to be paired rather than stop when there is none")
}

func (e *env) receive(ctx context.Context, args []string) error {
	fs := e.newFlagSet("receive")
	var o receiveOpts
	o.register(fs)
	c := &o.c
	rest, err := parseInterspersed(fs, args)
	if err != nil {
		return err
	}
	if len(rest) > 1 {
		return usagef("receive: unexpected argument %q", rest[1])
	}
	code := ""
	if len(rest) == 1 {
		if code, _, err = rendezvous.ParseCode(rest[0]); err != nil {
			return inputf("receive: %v", err)
		}
	}
	if o.out == "" {
		return usagef("receive: --out cannot be empty")
	}
	if err := c.checkTimeouts(); err != nil {
		return err
	}
	if info, err := os.Stat(o.out); err == nil && !info.IsDir() {
		return inputf("receive: %s is not a folder", o.out)
	}

	l, err := e.loadNetwork(&c.net)
	if err != nil {
		return err
	}
	saved := o.from != "" || o.inbox
	switch {
	case o.from != "" && o.inbox:
		return usagef("receive: --from and --inbox do not go together")
	case saved && code != "":
		return usagef("receive: a code is not needed with --from or --inbox")
	case saved && c.manual:
		return usagef("receive: --manual does not go with --from or --inbox")
	case code != "" && c.manual:
		return usagef("receive: --manual does not take a code")
	case o.waitDevices && !o.inbox:
		return usagef("receive: --wait-for-devices goes with --inbox")
	}
	var devs []devices.Device
	if o.from != "" {
		d, err := e.device(o.from)
		if err != nil {
			return err
		}
		devs = []devices.Device{d}
	} else if o.inbox {
		s, err := e.loadDevices()
		if err != nil {
			return err
		}
		if devs = s.List(); len(devs) == 0 && !o.waitDevices {
			return inputf("receive: no saved devices; pair one with 'beam pair'")
		}
	}

	in := lineinput.New(e.stdin)
	pasted := ""
	if code == "" && !saved && !c.manual {
		if code, pasted, err = e.askCode(ctx, c, in); err != nil {
			return err
		}
		if pasted != "" {
			c.manual = true // they pasted a copy-and-paste offer instead
		}
	}
	server := ""
	if code != "" || saved {
		// Copy and paste never uses the server, so only check it when needed.
		if usePairing, err := pairing(c, l); err != nil {
			return err
		} else if usePairing {
			server = l.Server
		}
	}

	r := receiveRun{e: e, c: c, l: l, in: in, out: o.out, yes: o.yes, noResume: o.noResume, waitDevices: o.waitDevices}
	if saved {
		return r.fromDevices(ctx, server, devs, o.inbox)
	}
	rep := ui.New(c.mode(e.tty), e.stdout, e.stderr, false)
	var sig transfer.Signaler
	if code != "" {
		rep.Status("Pairing with the sender")
		ch, err := e.joinCode(ctx, c, server, code)
		if err != nil {
			rep.Finish(transfer.Result{}, err)
			return err
		}
		defer ch.Close()
		sig = ch
	} else {
		m := e.signaler(c, in, rep, "sender")
		m.Pending = pasted
		sig = m
	}
	return r.run(ctx, rep, sig, code != "", "")
}

// askCode asks for the sender's code until a valid one is typed. A pasted
// copy-and-paste offer is returned as pasted instead, to be used as such.
func (e *env) askCode(ctx context.Context, c *common, in *lineinput.Reader) (code, pasted string, err error) {
	// The prompt is skipped in quiet and JSON modes, but a mistake is
	// always explained.
	prompt := e.stderr
	if c.json || c.quiet {
		prompt = io.Discard
	}
	fmt.Fprint(prompt, "Code from the sender: ")
	for {
		line, err := in.ReadLine(ctx)
		if errors.Is(err, io.EOF) {
			fmt.Fprintln(prompt)
			return "", "", inputf("receive: no code given (run 'beam receive CODE', or --manual to copy and paste)")
		}
		if err != nil {
			return "", "", err
		}
		line = strings.TrimSpace(line)
		if line == "" {
			fmt.Fprint(prompt, "Code from the sender: ")
			continue
		}
		var desc webrtc.SessionDescription
		if manual.Decode(line, &desc) == nil && desc.Type == webrtc.SDPTypeOffer {
			return "", line, nil
		}
		// A pasted command line ("beam receive --server x CODE") ends with
		// the code.
		if fields := strings.Fields(line); len(fields) > 1 && fields[0] == "beam" {
			line = fields[len(fields)-1]
		}
		code, _, err = rendezvous.ParseCode(line)
		if err == nil {
			return code, "", nil
		}
		if prompt == io.Discard {
			fmt.Fprintln(e.stderr, protocol.SanitizeText(err.Error()))
		} else {
			fmt.Fprintf(e.stderr, "%s. Try again: ", protocol.SanitizeText(err.Error()))
		}
	}
}

// receiveRun is one beam receive: what to run each transfer with.
type receiveRun struct {
	e        *env
	c        *common
	l        netconfig.Loaded
	in       *lineinput.Reader
	out      string
	yes      bool
	noResume bool
	// waitDevices keeps an inbox waiting while no device is paired.
	waitDevices bool
}

// run receives one transfer over sig. direct means the reply reaches the
// sender at once (no paste); from names the saved device it comes from.
func (r *receiveRun) run(ctx context.Context, rep ui.Reporter, sig transfer.Signaler, direct bool, from string) error {
	confirm := func(ctx context.Context, m protocol.Manifest) (bool, error) {
		if r.yes {
			return true, nil
		}
		return askConsent(ctx, r.e.stderr, r.in, m, from)
	}
	opts := r.e.options(r.c, r.l, rep, sig)
	if direct {
		// The reply reaches the sender at once, so there is no paste to
		// wait for: an unreachable peer gets the usual connect timeout.
		opts.ReplyTimeout = r.c.connectTimeout
	}
	receiver := transfer.NewReceiver(transfer.ReceiverOptions{Options: opts, Dir: r.out, Confirm: confirm, NoResume: r.noResume})
	res, err := receiver.Run(ctx)
	if direct && errors.Is(err, transfer.ErrReplyTimeout) {
		err = fmt.Errorf("%w after %s", transfer.ErrConnectTimeout, r.c.connectTimeout)
	}
	rep.Finish(res, err)
	return err
}

// fromDevices waits for saved devices and receives from them: one transfer,
// or (inbox) one after another until interrupted.
func (r *receiveRun) fromDevices(ctx context.Context, server string, devs []devices.Device, inbox bool) error {
	e, c := r.e, r.c
	// After a failure to wait (say, no network yet), an inbox retries quietly,
	// less and less often, until it works again.
	retry, failing, idle := 5*time.Second, false, false
	for first := true; ; first = false {
		if inbox && !first {
			// Pick up devices paired or removed while the inbox runs; on a
			// read error, keep the list we have. Any warning about the file
			// was shown at the start, so do not repeat it every round.
			if dir, err := e.devicesDir(); err == nil {
				if s, err := devices.Load(dir); err == nil {
					devs = s.List()
				}
			}
		}
		if len(devs) == 0 {
			if !r.waitDevices {
				return inputf("receive: no saved devices left")
			}
			if !idle && !c.quiet && !c.json {
				fmt.Fprintln(e.stderr, "No paired devices; waiting for one ('beam pair').")
			}
			idle = true
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(devicePoll):
			}
			continue
		}
		idle = false
		if !c.quiet && !c.json && !failing {
			if inbox {
				fmt.Fprintf(e.stderr, "Waiting for transfers from %s (Ctrl-C to stop).\n", deviceNames(devs))
			} else {
				fmt.Fprintf(e.stderr, "Waiting for %s. On it, run: beam send --to <this computer> <files>\n", devs[0].Name)
			}
		}
		m, err := e.meetFrom(ctx, server, devs, inbox)
		switch {
		case err == nil:
			retry, failing = 5*time.Second, false
			rep := ui.New(c.mode(e.tty), e.stdout, e.stderr, false)
			err = r.run(ctx, rep, m.ch, true, m.device.Name)
			m.Close()
		case !inbox || ctx.Err() != nil:
			return err
		default:
			if !failing {
				fmt.Fprintf(e.stderr, "beam: %s\nRetrying until it works (Ctrl-C to stop).\n", protocol.SanitizeText(err.Error()))
			}
			failing = true
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(retry):
			}
			retry = min(2*retry, time.Minute)
		}
		if !inbox {
			return err
		}
		if ctx.Err() != nil {
			return ctx.Err() // an inbox ends only when interrupted
		}
	}
}

// devicePoll is how often an inbox with no paired devices looks again.
const devicePoll = 30 * time.Second

// maxListed bounds how many manifest entries the consent prompt lists.
const maxListed = 10

func askConsent(ctx context.Context, w io.Writer, in *lineinput.Reader, m protocol.Manifest, from string) (bool, error) {
	if from != "" {
		fmt.Fprintf(w, "\nIncoming from %s: %s\n", protocol.SanitizeText(from), ui.Summary(m))
	} else {
		fmt.Fprintf(w, "\nIncoming: %s\n", ui.Summary(m))
	}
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

// shortFlag matches a one-letter flag written with two dashes.
var shortFlag = regexp.MustCompile(`--([A-Za-z])\b`)

// parseInterspersed parses flags that may appear before, between, or after
// positional arguments. Everything after "--" is positional.
func parseInterspersed(fs *flag.FlagSet, args []string) ([]string, error) {
	var positional []string
	for len(args) > 0 {
		if err := fs.Parse(args); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				return nil, err
			}
			// The flag package writes flags with one dash; help uses two
			// for long flags.
			msg := strings.NewReplacer(
				"flag provided but not defined: -", "unknown flag --",
				"flag needs an argument: -", "flag needs a value: --",
				" for flag -", " for flag --",
				" for -", " for --",
			).Replace(err.Error())
			msg = shortFlag.ReplaceAllString(msg, "-$1")
			return nil, usagef("%s: %s", fs.Name(), msg)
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

// describePathError turns a failure to read a file given on the command line
// into a plain sentence: "photos/a.jpg: no such file or folder".
func describePathError(err error) string {
	var pe *fs.PathError
	if !errors.As(err, &pe) {
		return err.Error()
	}
	switch {
	case errors.Is(pe.Err, fs.ErrNotExist):
		return pe.Path + ": no such file or folder"
	case errors.Is(pe.Err, fs.ErrPermission):
		return pe.Path + ": permission denied"
	}
	return pe.Path + ": " + pe.Err.Error()
}
