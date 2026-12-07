package lineinput

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"time"
)

func TestReadLineSequenceAndEOF(t *testing.T) {
	in := New(strings.NewReader("one\r\n\ntwo\nlast"))
	ctx := context.Background()
	for _, want := range []string{"one", "", "two", "last"} {
		got, err := in.ReadLine(ctx)
		if err != nil || got != want {
			t.Fatalf("ReadLine = %q, %v; want %q", got, err, want)
		}
	}
	if _, err := in.ReadLine(ctx); !errors.Is(err, io.EOF) {
		t.Fatalf("after last line: %v, want EOF", err)
	}
}

func TestReadLineLimits(t *testing.T) {
	exact := strings.Repeat("a", MaxLineLen)
	got, err := New(strings.NewReader(exact + "\n")).ReadLine(context.Background())
	if err != nil || len(got) != MaxLineLen {
		t.Fatalf("exact limit: %d bytes, %v", len(got), err)
	}
	if _, err := New(strings.NewReader(exact + "a\n")).ReadLine(context.Background()); !errors.Is(err, ErrLineTooLong) {
		t.Fatalf("over limit: %v", err)
	}
	if _, err := New(strings.NewReader(exact + "a")).ReadLine(context.Background()); !errors.Is(err, ErrLineTooLong) {
		t.Fatalf("over limit at EOF: %v", err)
	}
}

func TestCancelledReadHandsLineToNextCaller(t *testing.T) {
	pr, pw := io.Pipe()
	defer pw.Close()
	in := New(pr)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := in.ReadLine(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("cancelled read: %v", err)
	}

	go func() { _, _ = io.WriteString(pw, "kept\n") }()
	got, err := in.ReadLine(context.Background())
	if err != nil || got != "kept" {
		t.Fatalf("next read = %q, %v; want the line the cancelled read was waiting for", got, err)
	}
}
