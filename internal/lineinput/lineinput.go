// Package lineinput reads lines from an interactive stream (normally stdin)
// with context cancellation. Every prompt in a session shares one Reader so
// input buffered for one prompt is never lost to another.
package lineinput

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
)

// MaxLineLen bounds a single input line. It is large enough for a pasted
// signaling blob.
const MaxLineLen = 1 << 20

// ErrLineTooLong is returned for a line longer than MaxLineLen. The stream is
// left mid-line, so callers should stop reading after it.
var ErrLineTooLong = fmt.Errorf("input line exceeds %d bytes", MaxLineLen)

type result struct {
	line string
	err  error
}

// Reader returns one line at a time. A read abandoned by context cancellation
// keeps running in the background and its line is handed to the next caller,
// so no input is dropped.
type Reader struct {
	r *bufio.Reader

	mu      sync.Mutex
	pending chan result
}

// New wraps r. A *bufio.Reader is used as is so its buffered input is kept.
func New(r io.Reader) *Reader {
	br, ok := r.(*bufio.Reader)
	if !ok {
		br = bufio.NewReader(r)
	}
	return &Reader{r: br}
}

// ReadLine returns the next line without its line ending. A final line with no
// newline is returned with a nil error; after that, io.EOF.
func (in *Reader) ReadLine(ctx context.Context) (string, error) {
	in.mu.Lock()
	ch := in.pending
	if ch == nil {
		ch = make(chan result, 1)
		in.pending = ch
		go func() {
			line, err := readLine(in.r)
			ch <- result{line, err}
		}()
	}
	in.mu.Unlock()

	select {
	case res := <-ch:
		in.mu.Lock()
		in.pending = nil
		in.mu.Unlock()
		return res.line, res.err
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

func readLine(r *bufio.Reader) (string, error) {
	var line []byte
	for {
		chunk, err := r.ReadSlice('\n')
		line = append(line, chunk...)
		if len(line) > MaxLineLen+2 {
			return "", ErrLineTooLong
		}
		switch {
		case err == nil:
			line = line[:len(line)-1]
			if n := len(line); n > 0 && line[n-1] == '\r' {
				line = line[:n-1]
			}
			if len(line) > MaxLineLen {
				return "", ErrLineTooLong
			}
			return string(line), nil
		case errors.Is(err, bufio.ErrBufferFull):
			continue
		case errors.Is(err, io.EOF):
			if len(line) == 0 {
				return "", io.EOF
			}
			if len(line) > MaxLineLen {
				return "", ErrLineTooLong
			}
			return string(line), nil
		default:
			return "", fmt.Errorf("read input: %w", err)
		}
	}
}
