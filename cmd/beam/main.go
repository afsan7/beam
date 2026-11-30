package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"

	"github.com/afsan7/beam/session/receive"
	"github.com/afsan7/beam/session/send"
)

type usageError struct {
	err error
}

func (e usageError) Error() string {
	return e.err.Error()
}

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintf(os.Stderr, "beam: %v\n\n", err)
		var uerr usageError
		if errors.As(err, &uerr) {
			printUsage(os.Stderr)
		}
		os.Exit(1)
	}
}

func run(args []string) error {
	if len(args) == 0 {
		printUsage(os.Stdout)
		return nil
	}

	switch args[0] {
	case "help", "-h", "--help":
		printUsage(os.Stdout)
		return nil
	case "send":
		return runSend(args[1:])
	case "receive":
		return runReceive(args[1:])
	default:
		return usageError{err: fmt.Errorf("unknown command %q", args[0])}
	}
}

func runSend(args []string) error {
	sendFlags := flag.NewFlagSet("send", flag.ContinueOnError)
	sendFlags.SetOutput(os.Stderr)
	sendFlags.Usage = func() {
		printSendUsage(sendFlags.Output())
	}

	if err := sendFlags.Parse(args); err != nil {
		return usageError{err: err}
	}

	paths, err := validateSendPaths(sendFlags.Args())
	if err != nil {
		return usageError{err: err}
	}

	session := send.NewSession(len(paths))
	return session.SetupConnection(paths)
}

func runReceive(args []string) error {
	receiveFlags := flag.NewFlagSet("receive", flag.ContinueOnError)
	receiveFlags.SetOutput(os.Stderr)

	outDir := receiveFlags.String("out", "./downloads", "directory to write received files into")
	receiveFlags.Usage = func() {
		printReceiveUsage(receiveFlags.Output())
	}

	if err := receiveFlags.Parse(args); err != nil {
		return usageError{err: err}
	}
	if len(receiveFlags.Args()) > 0 {
		return usageError{err: fmt.Errorf("unexpected extra arguments: %v", receiveFlags.Args())}
	}

	resolvedDir, err := validateReceiveDir(*outDir)
	if err != nil {
		return usageError{err: err}
	}

	session := receive.NewSession(resolvedDir)
	return session.SetupConnection()
}

func validateSendPaths(args []string) ([]string, error) {
	if len(args) == 0 {
		return nil, errors.New("no files provided")
	}

	paths := make([]string, 0, len(args))
	for _, path := range args {
		info, err := os.Stat(path)
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return nil, fmt.Errorf("file does not exist: %s", path)
			}
			return nil, fmt.Errorf("checking %s: %w", path, err)
		}
		if info.IsDir() {
			return nil, fmt.Errorf("directories are not supported yet: %s", path)
		}

		absPath, err := filepath.Abs(path)
		if err != nil {
			return nil, fmt.Errorf("resolving %s: %w", path, err)
		}
		paths = append(paths, absPath)
	}

	return paths, nil
}

func validateReceiveDir(dir string) (string, error) {
	if dir == "" {
		return "", errors.New("output directory cannot be empty")
	}

	absDir, err := filepath.Abs(dir)
	if err != nil {
		return "", fmt.Errorf("resolving output directory %s: %w", dir, err)
	}

	info, err := os.Stat(absDir)
	if err == nil && !info.IsDir() {
		return "", fmt.Errorf("output path is not a directory: %s", absDir)
	}
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return "", fmt.Errorf("checking output directory %s: %w", absDir, err)
	}

	return absDir, nil
}

func printUsage(w io.Writer) {
	fmt.Fprintln(w, "beam transfers files peer-to-peer over WebRTC with manual SDP exchange.")
	fmt.Fprintln(w)
	fmt.Fprintln(w, "Usage:")
	fmt.Fprintln(w, "  beam send <file> [file...]")
	fmt.Fprintln(w, "  beam receive [--out <dir>]")
	fmt.Fprintln(w, "  beam help")
	fmt.Fprintln(w)
	fmt.Fprintln(w, "Examples:")
	fmt.Fprintln(w, "  beam send notes.txt photo.jpg")
	fmt.Fprintln(w, "  beam receive --out ./downloads")
}

func printSendUsage(w io.Writer) {
	fmt.Fprintln(w, "Usage:")
	fmt.Fprintln(w, "  beam send <file> [file...]")
	fmt.Fprintln(w)
	fmt.Fprintln(w, "Description:")
	fmt.Fprintln(w, "  Starts the sender flow, prints an encoded SDP offer, and waits for the receiver's SDP answer.")
}

func printReceiveUsage(w io.Writer) {
	fmt.Fprintln(w, "Usage:")
	fmt.Fprintln(w, "  beam receive [--out <dir>]")
	fmt.Fprintln(w)
	fmt.Fprintln(w, "Description:")
	fmt.Fprintln(w, "  Starts the receiver flow, reads the sender's SDP offer from stdin, and writes received files to the output directory.")
}
