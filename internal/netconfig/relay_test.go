package netconfig

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/afsan7/beam/internal/protocol"
	"github.com/afsan7/beam/internal/signaling/memory"
	"github.com/afsan7/beam/internal/transfer"
	"github.com/pion/logging"
	"github.com/pion/turn/v5"
	"github.com/pion/webrtc/v4"
)

// startTURN runs a TURN server on UDP loopback and returns its URL and a
// counter of successful authentications.
func startTURN(t *testing.T, user, pass string) (string, *atomic.Int32) {
	t.Helper()
	conn, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	const realm = "beam.test"
	key := turn.GenerateAuthKey(user, realm, pass)
	var auths atomic.Int32
	server, err := turn.NewServer(turn.ServerConfig{
		Realm:         realm,
		LoggerFactory: logging.NewDefaultLoggerFactory(),
		AuthHandler: func(ra *turn.RequestAttributes) (string, []byte, bool) {
			if ra.Username != user {
				return "", nil, false
			}
			auths.Add(1)
			return user, key, true
		},
		PacketConnConfigs: []turn.PacketConnConfig{{
			PacketConn:            conn,
			RelayAddressGenerator: &turn.RelayAddressGeneratorStatic{RelayAddress: net.ParseIP("127.0.0.1"), Address: "127.0.0.1"},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = server.Close() })
	return "turn:" + conn.LocalAddr().String() + "?transport=udp", &auths
}

// noticeReporter records notices; everything else is ignored.
type noticeReporter struct {
	mu      sync.Mutex
	notices []string
}

func (r *noticeReporter) Status(string)                   {}
func (r *noticeReporter) Start(protocol.Manifest)         {}
func (r *noticeReporter) FileStart(protocol.Entry)        {}
func (r *noticeReporter) Progress(int64)                  {}
func (r *noticeReporter) FileDone(protocol.Entry, string) {}
func (r *noticeReporter) Notice(msg string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.notices = append(r.notices, msg)
}
func (r *noticeReporter) String() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return strings.Join(r.notices, "\n")
}

func transferOnce(t *testing.T, sendPeer, recvPeer func() (*webrtc.PeerConnection, error), sendRep, recvRep transfer.Reporter) {
	t.Helper()
	src := filepath.Join(t.TempDir(), "hello.txt")
	if err := os.WriteFile(src, []byte(strings.Repeat("relay ", 50_000)), 0o644); err != nil {
		t.Fatal(err)
	}
	plan, err := transfer.PlanPaths([]string{src})
	if err != nil {
		t.Fatal(err)
	}
	out := t.TempDir()
	a, b := memory.Pair()
	snd := transfer.NewSender(plan, transfer.SenderOptions{Options: transfer.Options{NewPeer: sendPeer, Signaler: a, Reporter: sendRep}, Lanes: 2})
	rcv := transfer.NewReceiver(transfer.ReceiverOptions{
		Options: transfer.Options{NewPeer: recvPeer, Signaler: b, Reporter: recvRep},
		Dir:     out,
		Confirm: func(context.Context, protocol.Manifest) (bool, error) { return true, nil },
	})
	errs := make(chan error, 2)
	go func() { _, err := snd.Run(context.Background()); errs <- err }()
	go func() { _, err := rcv.Run(context.Background()); errs <- err }()
	for range 2 {
		select {
		case err := <-errs:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(60 * time.Second):
			t.Fatal("transfer timed out")
		}
	}
	got, err := os.ReadFile(filepath.Join(out, "hello.txt"))
	want, _ := os.ReadFile(src)
	if err != nil || string(got) != string(want) {
		t.Fatalf("received file differs (%d vs %d bytes, %v)", len(got), len(want), err)
	}
}

// TestRelayOnlyTransfer sends a file with both peers forced through a local
// TURN server and checks that the connection reports the relay.
func TestRelayOnlyTransfer(t *testing.T) {
	url, auths := startTURN(t, "beam", "secret")
	relay := Config{NoSTUN: true, RelayOnly: true, TURN: []TURNServer{{URL: url, Username: "beam", Password: "secret"}}}
	if err := relay.Validate(); err != nil {
		t.Fatal(err)
	}
	sendRep, recvRep := &noticeReporter{}, &noticeReporter{}
	transferOnce(t, LoopbackWith(relay), LoopbackWith(relay), sendRep, recvRep)
	if auths.Load() == 0 {
		t.Fatal("the TURN server was never used")
	}
	for name, rep := range map[string]*noticeReporter{"sender": sendRep, "receiver": recvRep} {
		if !strings.Contains(rep.String(), "TURN relay") {
			t.Fatalf("%s notices do not mention the relay:\n%s", name, rep)
		}
	}
}

// TestOneSidedRelay gives only the sender a TURN server in relay-only mode;
// the receiver has no relay of its own and still connects through it.
func TestOneSidedRelay(t *testing.T) {
	url, _ := startTURN(t, "beam", "secret")
	relay := Config{NoSTUN: true, RelayOnly: true, TURN: []TURNServer{{URL: url, Username: "beam", Password: "secret"}}}
	sendRep, recvRep := &noticeReporter{}, &noticeReporter{}
	transferOnce(t, LoopbackWith(relay), Loopback(), sendRep, recvRep)
	if !strings.Contains(sendRep.String(), "your TURN relay") || !strings.Contains(recvRep.String(), "other side's TURN relay") {
		t.Fatalf("notices:\nsender: %s\nreceiver: %s", sendRep, recvRep)
	}
}

// TestDirectPathNotice checks the notice for a plain local connection.
func TestDirectPathNotice(t *testing.T) {
	sendRep, recvRep := &noticeReporter{}, &noticeReporter{}
	transferOnce(t, Loopback(), Loopback(), sendRep, recvRep)
	if !strings.Contains(sendRep.String(), "directly over a private network") {
		t.Fatalf("sender notices:\n%s", sendRep)
	}
}
