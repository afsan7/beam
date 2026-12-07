package main

import (
	"flag"
	"fmt"
	"io"
	"slices"
	"strings"
)

// cmdSpec describes a command for help, completion, and the man page. Its
// flags come from the same register function the command itself uses, so
// they cannot drift apart.
type cmdSpec struct {
	name    string
	args    string // what follows "beam name"
	summary string // one line for 'beam help'
	desc    string // paragraphs for 'beam name -h' and the man page
	// register adds the command's flags to fs (nil: no flags).
	register func(fs *flag.FlagSet)
	// groups orders the flags under headings; flags not listed go under
	// the last group.
	groups []flagGroup
	// subs are words that may follow the command (completion).
	subs []string
	// hide lists flags left out of help (they are accepted but not useful).
	hide []string
	// hidden commands are left out of help.
	hidden bool
}

type flagGroup struct {
	title string
	names []string
}

// shorthands maps one-letter flags to the long flag they stand for.
var shorthands = map[string]string{"q": "quiet", "o": "out", "y": "yes"}

// Network settings, and the flags every connecting command shares.
var (
	networkNames    = []string{"server", "stun", "no-stun", "turn", "turn-user", "relay-only", "config"}
	connectionGroup = flagGroup{"Connection", append(slices.Clone(networkNames), "connect-timeout", "idle-timeout")}
)

func commandSpecs() []cmdSpec {
	return []cmdSpec{
		{
			name: "send", args: "[flags] <file or folder>...", summary: "send files and folders",
			desc:     "Send files and folders. Prints a short code for the receiver: through the pairing server if one is set, otherwise on the local network. With --to, sends to a saved device with no code; with --manual, prints an offer to copy and paste instead. Symbolic links and special files inside folders are skipped.",
			register: func(fs *flag.FlagSet) { new(sendOpts).register(fs) },
			groups: []flagGroup{
				{"Options", []string{"to", "manual", "qr", "parallel", "json", "quiet"}},
				connectionGroup,
			},
		},
		{
			name: "receive", args: "[flags] [code]", summary: "receive files into the current folder",
			desc:     "Receive files. Asks for the sender's code if none is given, then finds the sender through the pairing server if one is set, otherwise on the local network. With --from or --inbox, waits for saved devices instead; with --manual, reads a pasted offer and prints a reply to paste back. Asks before saving anything, and never overwrites existing files.",
			register: func(fs *flag.FlagSet) { new(receiveOpts).register(fs) },
			groups: []flagGroup{
				{"Options", []string{"out", "yes", "from", "inbox", "manual", "no-resume", "json", "quiet"}},
				connectionGroup,
			},
			hide: []string{"wait-for-devices"},
		},
		{
			name: "pair", args: "[flags] [code]", summary: "pair with another computer once",
			desc:     "Pair with another computer once, so later transfers need no code: 'beam send --to NAME' on one, 'beam receive --from NAME' or 'beam inbox' on the other. Without a code, prints one for the other computer to use with 'beam pair CODE'.",
			register: func(fs *flag.FlagSet) { new(pairOpts).register(fs) },
			groups: []flagGroup{
				{"Options", []string{"name", "as", "qr", "json", "quiet"}},
				connectionGroup,
			},
		},
		{
			name: "devices", args: "[remove NAME | rename OLD NEW]", summary: "list, remove, or rename paired computers",
			desc:     "List saved devices, or forget or rename one. Forgetting a device here does not remove this computer from the other one; it only stops this one from meeting it.",
			register: func(fs *flag.FlagSet) { new(devicesOpts).register(fs) },
			groups:   []flagGroup{{"Options", []string{"json"}}},
			subs:     []string{"list", "remove", "rename"},
		},
		{
			name: "inbox", args: "[flags] | install [--out DIR] | uninstall | status", summary: "receive from paired computers, now or in the background",
			desc:     "Without a subcommand, waits for transfers from saved devices until interrupted, like 'beam receive --inbox'. 'beam inbox install' runs it in the background whenever you are logged in (launchd on macOS, a systemd user service on Linux), saving into --out (default ~/Beam on macOS, ~/Downloads elsewhere) without asking: only computers you paired can send. 'beam inbox status' shows whether it is installed and running; 'beam inbox uninstall' removes it.",
			register: func(fs *flag.FlagSet) { new(receiveOpts).register(fs) },
			groups: []flagGroup{
				{"Options", []string{"out", "yes", "no-resume", "json", "quiet"}},
				connectionGroup,
			},
			hide: []string{"from", "inbox", "manual", "wait-for-devices"},
			subs: []string{"install", "uninstall", "status"},
		},
		{
			name: "server", args: "[flags]", summary: "run a pairing server for codes across networks",
			desc:     "Run a pairing server, so codes work between computers on different networks. It only relays encrypted connection details; files never pass through it.",
			register: func(fs *flag.FlagSet) { new(serverOpts).register(fs) },
			groups:   []flagGroup{{"Options", []string{"listen", "tls-cert", "tls-key", "code-lifetime", "trust-proxy", "quiet"}}},
		},
		{
			name: "config", args: "[flags]", summary: "show the network settings in use",
			desc:     "Show the network settings send and receive would use, combining flags, environment variables, and the config file.",
			register: func(fs *flag.FlagSet) { new(netFlags).register(fs) },
			groups:   []flagGroup{{"Connection", networkNames}},
		},
		{
			name: "completion", args: "bash | zsh | fish", summary: "print a shell completion script",
			desc: "Print a completion script for your shell. For example:\n\n  bash:  echo 'source <(beam completion bash)' >> ~/.bashrc\n  zsh:   echo 'source <(beam completion zsh)' >> ~/.zshrc   (after compinit)\n  fish:  beam completion fish > ~/.config/fish/completions/beam.fish",
			subs: []string{"bash", "zsh", "fish"},
		},
		{name: "man", args: "", summary: "print the manual page (beam man > beam.1)", desc: "Print the manual page in man(7) format, for example: beam man > /usr/local/share/man/man1/beam.1"},
		{name: "version", args: "", summary: "print the version", desc: "Print the version and the protocol version."},
		{name: "help", args: "[command]", summary: "show help", desc: "Show help for beam or one command."},
		{name: "__complete", hidden: true},
	}
}

func findSpec(name string) (cmdSpec, bool) {
	if name == "recv" {
		name = "receive"
	}
	for _, s := range commandSpecs() {
		if s.name == name {
			return s, true
		}
	}
	return cmdSpec{}, false
}

// newFlagSet returns the flag set for command name. It prints nothing
// itself: run reports parse errors in one line, and prints the command's
// help for -h (flag.ErrHelp).
func (e *env) newFlagSet(name string) *flag.FlagSet {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	fs.Usage = func() {}
	return fs
}

// specFlags returns a flag set holding the flags of s (with throwaway
// targets), for help, completion, and the man page.
func specFlags(s cmdSpec) *flag.FlagSet {
	fs := flag.NewFlagSet(s.name, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	if s.register != nil {
		s.register(fs)
	}
	return fs
}

func printUsage(w io.Writer) {
	fmt.Fprint(w, "beam sends files directly between two computers.\n\nUsage:\n")
	for _, s := range commandSpecs() {
		if s.hidden {
			continue
		}
		left := "beam " + s.name
		if s.name == "send" || s.name == "receive" || s.name == "pair" {
			left += " " + strings.TrimPrefix(s.args, "[flags] ")
		}
		fmt.Fprintf(w, "  %-31s %s\n", left, s.summary)
	}
	fmt.Fprintf(w, "\n%s\n\nRun 'beam help <command>' or 'beam <command> -h' for its flags.\n", overview)
}

// overview introduces beam in 'beam help' and the man page.
const overview = `On one computer:      beam send photos/
On the other:         beam receive 7-harbor-lantern

Codes work as they are on the same network, and anywhere with a pairing
server (--server, BEAM_SERVER, or the config file). Computers you pair once
need no code: 'beam send --to laptop <files>', and 'beam inbox' on the laptop.
Files move peer-to-peer, encrypted, and are checked with SHA-256 before they
are saved. Existing files are never overwritten.

If two computers cannot reach each other directly, give either side a TURN
relay (--turn and --turn-user, or the config file that 'beam config' shows).`

// printCommandUsage prints one command's help: usage, description, and its
// flags under headings, with long names and their shorthands.
func printCommandUsage(w io.Writer, s cmdSpec, fs *flag.FlagSet) {
	usage := "beam " + s.name
	if s.args != "" {
		usage += " " + s.args
	}
	fmt.Fprintf(w, "Usage: %s\n\n%s\n", usage, wrap(s.desc, 80, ""))
	for _, g := range flagGroups(s, fs) {
		fmt.Fprintf(w, "\n%s:\n", g.title)
		for _, f := range g.flags {
			left, usage := flagSyntax(fs, f)
			if len(left) > 24 {
				fmt.Fprintf(w, "  %s\n%s\n", left, wrap(usage, 80, strings.Repeat(" ", 28)))
				continue
			}
			fmt.Fprintf(w, "  %-24s  %s\n", left, strings.TrimLeft(wrap(usage, 80, strings.Repeat(" ", 28)), " "))
		}
	}
}

type shownGroup struct {
	title string
	flags []*flag.Flag
}

// flagGroups sorts the long flags of fs into s's groups; shorthands are
// shown with their long flag.
func flagGroups(s cmdSpec, fs *flag.FlagSet) []shownGroup {
	if len(s.groups) == 0 {
		return nil
	}
	placed := map[string]bool{}
	var out []shownGroup
	for _, g := range s.groups {
		sg := shownGroup{title: g.title}
		for _, name := range g.names {
			if f := fs.Lookup(name); f != nil {
				sg.flags = append(sg.flags, f)
				placed[name] = true
			}
		}
		out = append(out, sg)
	}
	for _, name := range s.hide {
		placed[name] = true
	}
	last := &out[len(out)-1]
	fs.VisitAll(func(f *flag.Flag) {
		if _, short := shorthands[f.Name]; !placed[f.Name] && !(short && fs.Lookup(shorthands[f.Name]) != nil) {
			last.flags = append(last.flags, f)
		}
	})
	kept := out[:0]
	for _, g := range out {
		if len(g.flags) > 0 {
			kept = append(kept, g)
		}
	}
	return kept
}

// flagSyntax returns how a flag is written ("-o, --out folder") and its
// description, with any non-empty default.
func flagSyntax(fs *flag.FlagSet, f *flag.Flag) (string, string) {
	name, usage := flag.UnquoteUsage(f)
	left := "    --" + f.Name
	for short, long := range shorthands {
		if long == f.Name && fs.Lookup(short) != nil {
			left = "-" + short + ", --" + f.Name
		}
	}
	if name != "" {
		left += " " + name
	}
	switch f.DefValue {
	case "", "false", "0", "0s", "[]":
	default:
		usage += fmt.Sprintf(" (default %s)", f.DefValue)
	}
	return left, usage
}

// takesValue reports whether a flag needs a value (it is not a switch).
func takesValue(f *flag.Flag) bool {
	b, ok := f.Value.(interface{ IsBoolFlag() bool })
	return !ok || !b.IsBoolFlag()
}

// wrap word-wraps text to width columns, indenting every line; blank lines
// and lines that start with spaces are kept as they are.
func wrap(text string, width int, indent string) string {
	var out []string
	for _, para := range strings.Split(text, "\n") {
		if para == "" || strings.HasPrefix(para, " ") {
			out = append(out, indent+para)
			continue
		}
		line := indent
		for _, word := range strings.Fields(para) {
			if len(line) > len(indent) && len(line)+1+len(word) > width {
				out = append(out, line)
				line = indent
			}
			if len(line) > len(indent) {
				line += " "
			}
			line += word
		}
		out = append(out, line)
	}
	return strings.Join(out, "\n")
}
