// Command beam sends files directly between two computers over WebRTC.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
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
	// lan configures local-network discovery (tests use loopback).
	lan lan.Options
	// devices overrides the directory of saved devices (tests).
	devices string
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
	case "server":
		return e.server(ctx, args[1:])
	case "config":
		return e.config(args[1:])
	case "pair":
		return e.pair(ctx, args[1:])
	case "devices":
		return e.devicesCmd(args[1:])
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
	fs.StringVar(&n.config, "config", "", "config file (default "+defaultConfigPath()+")")
	fs.Var(&n.stun, "stun", "STUN server URL (repeatable; default "+netconfig.DefaultSTUN+")")
	fs.BoolVar(&n.noSTUN, "no-stun", false, "use no STUN server (local network only, unless a TURN relay is set)")
	fs.Var(&n.turn, "turn", "TURN relay URL such as turn:turn.example.com:3478 (repeatable)")
	fs.StringVar(&n.turnUser, "turn-user", "", "username for --turn relays; the password comes from "+netconfig.EnvTURNPassword)
	fs.BoolVar(&n.relayOnly, "relay-only", false, "send everything through the TURN relay, never directly")
	fs.StringVar(&n.server, "server", "", "pairing server address, for short codes instead of copy and paste (or "+netconfig.EnvServer+")")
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
	fs.BoolVar(&c.manual, "manual", false, "copy and paste connection details instead of using a short code")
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
		return false, usageError{err.Error()}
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

// showCode prints the pairing code: alone on stdout (or as a JSON event),
// with instructions on stderr.
func (e *env) showCode(c *common, rep ui.Reporter, code, server string) error {
	if c.json {
		return rep.Signal("code", code)
	}
	if !c.quiet {
		fmt.Fprintf(e.stderr, "On the other computer, run:\n\n    beam receive %s\n\n(%s; the code works once)\n", code, codeHint(server))
	}
	_, err := fmt.Fprintln(e.stdout, code)
	return err
}

// server runs a pairing server until interrupted.
func (e *env) server(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("server", flag.ContinueOnError)
	fs.SetOutput(e.stderr)
	listen := fs.String("listen", ":8080", "address to listen on")
	cert := fs.String("tls-cert", "", "TLS certificate file (serve wss:// directly; or put a TLS proxy in front)")
	key := fs.String("tls-key", "", "TLS key file")
	wait := fs.Duration("code-lifetime", 30*time.Minute, "how long a code waits for its receiver")
	quiet := fs.Bool("quiet", false, "do not log pairings")
	trustProxy := fs.Bool("trust-proxy", false, "rate-limit by the X-Forwarded-For address a reverse proxy adds (only behind one)")
	fs.Usage = func() {
		printCommandUsage(fs, "server [flags]", "Run a pairing server, so senders can share short codes like 7-harbor-lantern.\nIt only relays encrypted connection details; files never pass through it.")
	}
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

func (e *env) send(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("send", flag.ContinueOnError)
	fs.SetOutput(e.stderr)
	var c common
	c.register(fs)
	lanes := fs.Int("parallel", transfer.DefaultLanes, fmt.Sprintf("parallel connections to use (1-%d)", protocol.MaxLanes))
	to := fs.String("to", "", "send to a saved device (see 'beam pair'), with no code")
	fs.Usage = func() {
		printCommandUsage(fs, "send [flags] <file or folder>...", "Send files and folders. Prints a short code for the receiver: through the pairing server\nif one is set, otherwise on the local network. With --to, sends to a saved device;\nwith --manual, prints an offer to paste instead. Symbolic links and special files\ninside folders are skipped.")
	}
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
	var dev devices.Device
	if *to != "" {
		if dev, err = e.device(*to); err != nil {
			return err
		}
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

	l, err := e.loadNetwork(&c.net)
	if err != nil {
		return err
	}
	usePairing, err := pairing(&c, l)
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
		ch, err := e.meetTo(ctx, &c, server, dev)
		if err != nil {
			rep.Finish(transfer.Result{}, err)
			return err
		}
		defer ch.Close()
		sig = ch
	case c.manual:
		sig = e.signaler(&c, lineinput.New(e.stdin), rep, "receiver")
	default:
		host, err := e.openCode(ctx, &c, server)
		if err != nil {
			rep.Finish(transfer.Result{}, err)
			return err
		}
		defer host.Close()
		if err := e.showCode(&c, rep, host.Code(), server); err != nil {
			rep.Finish(transfer.Result{}, err)
			return err
		}
		sig = host.Host
	}
	sender := transfer.NewSender(plan, transfer.SenderOptions{Options: e.options(&c, l, rep, sig), Lanes: *lanes})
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
	noResume := fs.Bool("no-resume", false, "start over instead of continuing an interrupted transfer, and keep nothing if this one fails")
	from := fs.String("from", "", "receive one transfer from a saved device (see 'beam pair'), with no code")
	inbox := fs.Bool("inbox", false, "keep receiving transfers from any saved device until interrupted")
	fs.Usage = func() {
		printCommandUsage(fs, "receive [flags] [code]", "Receive files. With a code from the sender, finds it through the pairing server if one\nis set, otherwise on the local network. With --from or --inbox, waits for saved devices.\nWithout any of these, reads the sender's pasted offer and prints a reply to paste back.\nAsks before saving anything.")
	}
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
			return usagef("receive: %v", err)
		}
	}
	if *out == "" {
		return usagef("receive: --out cannot be empty")
	}
	if err := c.checkTimeouts(); err != nil {
		return err
	}
	if info, err := os.Stat(*out); err == nil && !info.IsDir() {
		return usagef("receive: %s is not a directory", *out)
	}

	l, err := e.loadNetwork(&c.net)
	if err != nil {
		return err
	}
	saved := *from != "" || *inbox
	switch {
	case *from != "" && *inbox:
		return usagef("receive: --from and --inbox do not go together")
	case saved && code != "":
		return usagef("receive: a code is not needed with --from or --inbox")
	case saved && c.manual:
		return usagef("receive: --manual does not go with --from or --inbox")
	case code != "" && c.manual:
		return usagef("receive: --manual does not take a code")
	}
	var devs []devices.Device
	if *from != "" {
		d, err := e.device(*from)
		if err != nil {
			return err
		}
		devs = []devices.Device{d}
	} else if *inbox {
		s, err := e.loadDevices()
		if err != nil {
			return err
		}
		if devs = s.List(); len(devs) == 0 {
			return usagef("receive: no saved devices; pair one with 'beam pair'")
		}
	}
	server := ""
	if code != "" || saved {
		// Paste mode never uses the server, so only check it when needed.
		if usePairing, err := pairing(&c, l); err != nil {
			return err
		} else if usePairing {
			server = l.Server
		}
	}

	in := lineinput.New(e.stdin)
	r := receiveRun{e: e, c: &c, l: l, in: in, out: *out, yes: *yes, noResume: *noResume}
	if saved {
		return r.fromDevices(ctx, server, devs, *inbox)
	}
	rep := ui.New(c.mode(e.tty), e.stdout, e.stderr, false)
	var sig transfer.Signaler
	if code != "" {
		rep.Status("Pairing with the sender")
		ch, err := e.joinCode(ctx, &c, server, code)
		if err != nil {
			rep.Finish(transfer.Result{}, err)
			return err
		}
		defer ch.Close()
		sig = ch
	} else {
		sig = e.signaler(&c, in, rep, "sender")
	}
	return r.run(ctx, rep, sig, code != "", "")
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
	retry, failing := 5*time.Second, false
	for first := true; ; first = false {
		if inbox && !first {
			// Pick up devices paired or removed while the inbox runs; on a
			// read error, keep the list we have.
			if s, err := e.loadDevices(); err == nil {
				if devs = s.List(); len(devs) == 0 {
					return usagef("receive: no saved devices left")
				}
			}
		}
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
  beam receive [flags] [code]    receive files into the current directory
  beam pair [code]               pair with another computer once
  beam devices                   list, remove, or rename paired computers
  beam server [flags]            run a pairing server for short codes
  beam config                    show the network settings in use
  beam version                   print the version
  beam help                      show this help

The sender prints a short code such as 7-harbor-lantern and the receiver runs
'beam receive 7-harbor-lantern'. Codes work on the same network as they are,
and anywhere with a pairing server (--server, BEAM_SERVER, or the config file).
With --manual, the sender prints an offer to paste into the receiver, which
prints a reply to paste back. Paired computers need no code at all:
'beam send --to laptop <path>' and 'beam receive --inbox' on the laptop.
Files move peer-to-peer, encrypted, and are checked with SHA-256 before they
are saved. Existing files are never overwritten.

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
