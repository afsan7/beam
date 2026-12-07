package main

import (
	"flag"
	"fmt"
	"slices"
	"strings"

	"github.com/afsan7/beam/internal/devices"
)

// Shell completion: the scripts below call the hidden 'beam __complete' with
// the words typed so far (the last one possibly empty) and offer what it
// prints. Its last line is a directive: ":files" to fall back to file names
// when there are no candidates, ":none" to offer nothing.

func (e *env) completion(args []string) error {
	if len(args) == 1 && (args[0] == "-h" || args[0] == "--help") {
		s, _ := findSpec("completion")
		printCommandUsage(e.stdout, s, specFlags(s))
		return nil
	}
	if len(args) != 1 {
		return usagef("completion: name a shell: bash, zsh, or fish")
	}
	script, ok := completionScripts[args[0]]
	if !ok {
		return inputf("completion: unsupported shell %q (bash, zsh, or fish)", args[0])
	}
	_, err := fmt.Fprint(e.stdout, script)
	return err
}

func (e *env) complete(words []string) error {
	cands, files := e.completions(words)
	for _, c := range cands {
		fmt.Fprintln(e.stdout, c)
	}
	directive := ":none"
	if files {
		directive = ":files"
	}
	_, err := fmt.Fprintln(e.stdout, directive)
	return err
}

// completions returns candidates for the last of words (the word being
// typed), and whether file names suit it when nothing else does.
func (e *env) completions(words []string) ([]string, bool) {
	if len(words) == 0 {
		words = []string{""}
	}
	cur, prev := words[len(words)-1], words[:len(words)-1]
	// Bash splits "--to=lap" into "--to", "=", "lap".
	if n := len(prev); n > 1 && prev[n-1] == "=" {
		prev = prev[:n-1]
	}
	if len(prev) == 0 {
		return filterPrefix(commandNames(), cur), false
	}
	cmd := prev[0]
	if cmd == "recv" {
		cmd = "receive"
	}
	if cmd == "help" {
		if len(prev) == 1 {
			return filterPrefix(commandNames(), cur), false
		}
		return nil, false
	}
	spec, ok := findSpec(cmd)
	if !ok || spec.hidden {
		return nil, true
	}
	fs := specFlags(spec)
	args := positionals(prev[1:], fs)
	if cmd == "inbox" && len(args) > 0 && args[0] == "install" {
		fs = flag.NewFlagSet("install", flag.ContinueOnError)
		new(inboxInstallOpts).register(fs)
	}

	// The value of the flag before?
	if last := prev[len(prev)-1]; len(prev) > 1 && strings.HasPrefix(last, "-") && !strings.Contains(last, "=") {
		if f := fs.Lookup(strings.TrimLeft(last, "-")); f != nil && takesValue(f) {
			switch f.Name {
			case "to", "from", "as":
				return filterPrefix(e.deviceNames(), cur), false
			case "out", "o", "config", "tls-cert", "tls-key":
				return nil, true
			}
			return nil, false // a value only the user knows
		}
	}
	if strings.HasPrefix(cur, "-") {
		var names []string
		fs.VisitAll(func(f *flag.Flag) {
			if _, short := shorthands[f.Name]; !short && !slices.Contains(spec.hide, f.Name) {
				names = append(names, "--"+f.Name)
			}
		})
		return filterPrefix(names, cur), false
	}

	switch cmd {
	case "send":
		return nil, true
	case "devices":
		switch {
		case len(args) == 0:
			return filterPrefix(spec.subs, cur), false
		case len(args) == 1 && (args[0] == "remove" || args[0] == "rename"):
			return filterPrefix(e.deviceNames(), cur), false
		}
	case "inbox", "completion":
		if len(args) == 0 {
			return filterPrefix(spec.subs, cur), false
		}
	}
	return nil, false
}

// positionals returns the words that are not flags or flag values.
func positionals(words []string, fs *flag.FlagSet) []string {
	var out []string
	for i := 0; i < len(words); i++ {
		w := words[i]
		if w == "--" {
			return append(out, words[i+1:]...)
		}
		if strings.HasPrefix(w, "-") && w != "-" {
			if f := fs.Lookup(strings.TrimLeft(w, "-")); f != nil && takesValue(f) && !strings.Contains(w, "=") {
				i++ // skip its value
			}
			continue
		}
		out = append(out, w)
	}
	return out
}

func commandNames() []string {
	var names []string
	for _, s := range commandSpecs() {
		if !s.hidden {
			names = append(names, s.name)
		}
	}
	return names
}

// deviceNames lists saved devices, or nothing if they cannot be read.
func (e *env) deviceNames() []string {
	dir, err := e.devicesDir()
	if err != nil {
		return nil
	}
	s, err := devices.Load(dir) // no warnings in the middle of a completion
	if err != nil {
		return nil
	}
	var names []string
	for _, d := range s.List() {
		names = append(names, d.Name)
	}
	return names
}

func filterPrefix(words []string, prefix string) []string {
	var out []string
	for _, w := range words {
		if strings.HasPrefix(w, prefix) {
			out = append(out, w)
		}
	}
	slices.Sort(out)
	return out
}

var completionScripts = map[string]string{
	"bash": `# bash completion for beam: source <(beam completion bash)
_beam_complete() {
    local cur=${COMP_WORDS[COMP_CWORD]} IFS=$'\n'
    local -a out
    out=($(beam __complete "${COMP_WORDS[@]:1:COMP_CWORD}" 2>/dev/null))
    COMPREPLY=()
    local n=${#out[@]} directive=":files"
    if (( n > 0 )); then
        directive=${out[n-1]}
        unset "out[n-1]"
    fi
    if (( ${#out[@]} > 0 )); then
        COMPREPLY=($(compgen -W "${out[*]}" -- "$cur"))
    elif [[ $directive == ":files" ]]; then
        compopt -o filenames 2>/dev/null
        COMPREPLY=($(compgen -f -- "$cur"))
    fi
}
complete -F _beam_complete beam
`,
	"zsh": `#compdef beam
# zsh completion for beam: source <(beam completion zsh), after compinit
_beam() {
    local -a out
    out=("${(@f)$(beam __complete "${(@)words[2,CURRENT]}" 2>/dev/null)}")
    local directive=${out[-1]}
    out=("${(@)out[1,-2]}")
    if (( ${#out} )); then
        compadd -- "${out[@]}"
    elif [[ $directive == ":files" ]]; then
        _files
    fi
}
if [[ $funcstack[1] == _beam ]]; then
    _beam "$@"
else
    compdef _beam beam
fi
`,
	"fish": `# fish completion for beam: beam completion fish > ~/.config/fish/completions/beam.fish
function __beam_complete
    set -l words (commandline -opc)[2..-1] (commandline -ct)
    set -l out (beam __complete $words 2>/dev/null)
    set -l directive $out[-1]
    set -e out[-1]
    if test (count $out) -gt 0
        printf '%s\n' $out
    else if test "$directive" = ":files"
        __fish_complete_path (commandline -ct)
    end
end
complete -c beam -f -a '(__beam_complete)'
`,
}
