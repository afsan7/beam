package main

import (
	"flag"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/afsan7/beam/internal/netconfig"
)

// man prints the manual page in man(7) format, generated from the same
// command descriptions and flags as the help.
func (e *env) man(args []string) error {
	if len(args) > 0 {
		if isHelp(args[0]) {
			return flag.ErrHelp
		}
		return usagef("man: unexpected argument %q", args[0])
	}
	writeMan(e.stdout, versionString(), time.Now())
	return nil
}

func writeMan(w io.Writer, version string, now time.Time) {
	p := func(format string, args ...any) { fmt.Fprintf(w, format+"\n", args...) }
	p(`.TH BEAM 1 %s "beam %s" "User Commands"`, now.Format("2006-01-02"), roff(version))
	p(".SH NAME")
	p(`beam \- send files directly between two computers`)
	p(".SH SYNOPSIS")
	for i, s := range commandSpecs() {
		if s.hidden || s.name == "help" {
			continue
		}
		if i > 0 {
			p(".br")
		}
		p(".B beam %s", s.name)
		if s.args != "" {
			p("%s", roff(s.args))
		}
	}
	p(".SH DESCRIPTION")
	// The overview's first paragraph is a two-line example, shown under
	// EXAMPLES instead.
	manText(w, strings.SplitN(strings.TrimSpace(overview), "\n\n", 2)[1])
	p(".SH COMMANDS")
	for _, s := range commandSpecs() {
		if s.hidden || s.name == "help" {
			continue
		}
		p(`.SS "beam %s"`, roff(strings.TrimSpace(s.name+" "+s.args)))
		manText(w, s.desc)
		fs := specFlags(s)
		for _, g := range flagGroups(s, fs) {
			p(".PP")
			p(`\fB%s:\fR`, roff(g.title))
			for _, f := range g.flags {
				left, usage := flagSyntax(fs, f)
				p(".TP")
				p(`\fB%s\fR`, roff(strings.TrimSpace(left)))
				p("%s", roff(usage))
			}
		}
	}
	p(".SH EXIT STATUS")
	for _, x := range []struct {
		code int
		what string
	}{
		{exitOK, "success: every file was saved (and, for the sender, acknowledged)"},
		{exitFailure, "the transfer failed"},
		{exitUsage, "a mistake on the command line, such as a missing file or a mistyped code"},
		{exitDeclined, "the receiver declined the transfer"},
		{exitInterrupted, "interrupted (Ctrl-C)"},
	} {
		p(".TP")
		p(".B %d", x.code)
		p("%s", roff(x.what))
	}
	p(".SH ENVIRONMENT")
	for _, v := range []struct{ name, what string }{
		{netconfig.EnvServer, "pairing server address (like --server)"},
		{netconfig.EnvSTUN, "STUN server URLs, separated by commas"},
		{netconfig.EnvNoSTUN, "set to 1 to use no STUN server"},
		{netconfig.EnvTURN, "TURN relay URLs, separated by commas"},
		{netconfig.EnvTURNUsername, "user name for the TURN relays"},
		{netconfig.EnvTURNPassword, "password for the TURN relays"},
		{netconfig.EnvRelayOnly, "set to 1 to send everything through the TURN relay"},
		{netconfig.EnvConfig, "config file to use instead of the default"},
	} {
		p(".TP")
		p(".B %s", v.name)
		p("%s", roff(v.what))
	}
	p(".PP")
	p("Flags beat environment variables, which beat the config file.")
	p(".SH FILES")
	p(".TP")
	p(`.I config.json`)
	p("Network settings, in the user configuration folder (see \\fBbeam config\\fR).")
	p(".TP")
	p(`.I devices.json`)
	p("Saved devices and their pairing secrets, beside config.json (readable only by you).")
	p(".SH EXAMPLES")
	for _, ex := range []struct{ cmd, what string }{
		{"beam send photos/", "send a folder; prints a code such as 7-harbor-lantern"},
		{"beam receive 7-harbor-lantern", "receive it on the other computer"},
		{"beam pair", "pair two computers once (run 'beam pair CODE' on the other)"},
		{"beam send --to laptop report.pdf", "send to a paired computer, with no code"},
		{"beam inbox install", "receive from paired computers in the background"},
	} {
		p(".TP")
		p(".B %s", roff(ex.cmd))
		p("%s", roff(ex.what))
	}
}

// manText writes help text as roff paragraphs, right after a heading;
// indented lines (examples) are kept as they are.
func manText(w io.Writer, text string) {
	for i, para := range strings.Split(text, "\n\n") {
		if i > 0 {
			fmt.Fprintln(w, ".PP")
		}
		lines := strings.Split(para, "\n")
		if strings.HasPrefix(lines[0], " ") {
			fmt.Fprintln(w, ".nf")
			for _, l := range lines {
				fmt.Fprintln(w, roff(l))
			}
			fmt.Fprintln(w, ".fi")
			continue
		}
		fmt.Fprintln(w, roff(strings.Join(lines, " ")))
	}
}

// roff escapes text for man(7): backslashes, hyphens (so they stay plain
// minus signs), and a leading period or apostrophe.
func roff(s string) string {
	s = strings.ReplaceAll(s, `\`, `\e`)
	s = strings.ReplaceAll(s, "-", `\-`)
	if strings.HasPrefix(s, ".") || strings.HasPrefix(s, "'") {
		s = `\&` + s
	}
	return s
}
