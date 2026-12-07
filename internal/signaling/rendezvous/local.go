package rendezvous

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"sync"
	"time"
)

// Local is a pairing server for the local network, run inside a Beam process
// while it waits for the other side. Only this computer may open codes or
// wait at mailboxes on it; other computers may only join, so it cannot be
// used as anyone else's pairing server.
type Local struct {
	ln     net.Listener
	srv    *http.Server
	cancel context.CancelFunc

	mu        sync.Mutex
	closed    bool
	wg        sync.WaitGroup
	closeOnce sync.Once
}

// Limits for a local server, which serves one person: a code, or a wait at
// each saved device's mailbox (at most 32 devices), plus the guests.
const (
	localMaxWaiting = 40
	localMaxConns   = 2 * localMaxWaiting
	localPerMinute  = 120
)

// Listen starts a local-network pairing server on addr (":0" for any free
// port on every interface).
func Listen(addr string) (*Local, error) {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("starting the local pairing server: %w", err)
	}
	return serveLocal(ln), nil
}

func serveLocal(ln net.Listener) *Local {
	ctx, cancel := context.WithCancel(context.Background())
	l := &Local{ln: ln, cancel: cancel}
	s := NewServer(ServerOptions{
		LocalHostsOnly: true,
		MaxConns:       localMaxConns,
		MaxWaiting:     localMaxWaiting,
		PerMinute:      localPerMinute,
	})
	// WebSocket handlers outlive http.Server.Close (their connections are
	// hijacked), so they run under ctx, which Close cancels, and are
	// counted so Close can wait for them.
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		l.mu.Lock()
		if l.closed {
			l.mu.Unlock()
			return
		}
		l.wg.Add(1)
		l.mu.Unlock()
		defer l.wg.Done()
		s.ServeHTTP(w, r)
	})
	l.srv = &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
		BaseContext:       func(net.Listener) context.Context { return ctx },
	}
	l.wg.Add(1)
	go func() {
		defer l.wg.Done()
		if err := l.srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			cancel()
		}
	}()
	return l
}

// Port is the TCP port the server listens on.
func (l *Local) Port() int { return l.ln.Addr().(*net.TCPAddr).Port }

// Addr is the address this computer's clients use to reach the server.
func (l *Local) Addr() string { return fmt.Sprintf("ws://127.0.0.1:%d", l.Port()) }

// Close stops the server and waits for its connections to end.
func (l *Local) Close() error {
	l.closeOnce.Do(func() {
		l.mu.Lock()
		l.closed = true
		l.mu.Unlock()
		l.cancel()
		_ = l.srv.Close()
		l.wg.Wait()
	})
	return nil
}
