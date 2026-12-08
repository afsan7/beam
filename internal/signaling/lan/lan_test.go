package lan

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"go.uber.org/goleak"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

// freePort returns a UDP port on 127.0.0.1 that was free a moment ago.
func freePort(t *testing.T) int {
	t.Helper()
	c, err := net.ListenUDP("udp4", &net.UDPAddr{IP: localhost.AsSlice()})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	return c.LocalAddr().(*net.UDPAddr).Port
}

func loopback(t *testing.T) Options {
	o := Options{Loopback: true, Port: freePort(t), Interval: 20 * time.Millisecond}
	for o.QueryPort == 0 || o.QueryPort == o.Port {
		o.QueryPort = freePort(t)
	}
	return o
}

// announce runs Announce until the test ends and checks it stopped cleanly.
func announce(t *testing.T, a Announcement, opts Options) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	errc := make(chan error, 1)
	go func() { errc <- Announce(ctx, a, opts) }()
	t.Cleanup(func() {
		cancel()
		if err := <-errc; !errors.Is(err, context.Canceled) {
			t.Errorf("Announce returned %v, want context.Canceled", err)
		}
	})
}

func key(b byte) []byte { return bytes.Repeat([]byte{b}, KeySize) }

func TestFindCode(t *testing.T) {
	opts := loopback(t)
	announce(t, Announcement{Port: 51234, Nameplate: 42}, opts)
	// Another code on the same network is not a competitor.
	announce(t, Announcement{Port: 51235, Nameplate: 43}, opts)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	// Many packets from the one announcer arrive during the ambiguity
	// window (20ms interval); that is not ambiguity.
	got, err := FindCode(ctx, 42, opts)
	if err != nil {
		t.Fatal(err)
	}
	if want := netip.MustParseAddrPort("127.0.0.1:51234"); got != want {
		t.Fatalf("FindCode = %v, want %v", got, want)
	}
}

func TestFindCodeAmbiguous(t *testing.T) {
	opts := loopback(t)
	announce(t, Announcement{Port: 51234, Nameplate: 7}, opts)
	announce(t, Announcement{Port: 51235, Nameplate: 7}, opts)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if got, err := FindCode(ctx, 7, opts); !errors.Is(err, ErrAmbiguous) {
		t.Fatalf("FindCode = %v, %v; want ErrAmbiguous", got, err)
	}
}

func TestFindCodeAmbiguousDefaultInterval(t *testing.T) {
	// With the default schedule a second announcer that just started is
	// heard within the window.
	opts := loopback(t)
	opts.Interval = 0
	announce(t, Announcement{Port: 51234, Nameplate: 7}, opts)
	announce(t, Announcement{Port: 51235, Nameplate: 7}, opts)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if got, err := FindCode(ctx, 7, opts); !errors.Is(err, ErrAmbiguous) {
		t.Fatalf("FindCode = %v, %v; want ErrAmbiguous", got, err)
	}
}

func TestFindMailbox(t *testing.T) {
	opts := loopback(t)
	announce(t, Announcement{Port: 40000, Keys: [][]byte{key(1), key(2), key(3)}}, opts)
	// Code announcements never match a mailbox.
	announce(t, Announcement{Port: 40001, Nameplate: 42}, opts)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	got, err := FindMailbox(ctx, key(2), opts)
	if err != nil {
		t.Fatal(err)
	}
	if want := netip.MustParseAddrPort("127.0.0.1:40000"); got != want {
		t.Fatalf("FindMailbox = %v, want %v", got, want)
	}

	ctx, cancel = context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	if got, err := FindMailbox(ctx, key(9), opts); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("FindMailbox with a wrong key = %v, %v; want a timeout", got, err)
	}
}

// capture reads n raw announcement datagrams sent to opts' port.
func capture(t *testing.T, opts Options, n int) [][]byte {
	t.Helper()
	c, err := net.ListenUDP("udp4", &net.UDPAddr{IP: localhost.AsSlice(), Port: opts.Port})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	c.SetReadDeadline(time.Now().Add(5 * time.Second))
	var out [][]byte
	buf := make([]byte, 2048)
	for len(out) < n {
		m, _, err := c.ReadFromUDPAddrPort(buf)
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, bytes.Clone(buf[:m]))
	}
	return out
}

func TestMailboxPacketsAreUnlinkable(t *testing.T) {
	opts := loopback(t)
	opts.Interval = 5 * time.Millisecond
	keys := [][]byte{key(1), key(2)}
	announce(t, Announcement{Port: 40000, Keys: keys}, opts)

	nonces := map[string]bool{}
	tags := map[string]bool{}
	for _, raw := range capture(t, opts, 10) {
		p, ok := parse(raw)
		if !ok {
			t.Fatalf("announcer sent an invalid packet: %s", raw)
		}
		if p.ID != nil || p.Code != 0 || len(p.Tags) != len(keys) {
			t.Fatalf("unexpected mailbox packet: %s", raw)
		}
		if nonces[string(p.Nonce)] {
			t.Fatalf("nonce repeated: %s", raw)
		}
		nonces[string(p.Nonce)] = true
		for _, tg := range p.Tags {
			if tags[string(tg)] {
				t.Fatalf("tag repeated: %s", raw)
			}
			tags[string(tg)] = true
		}
		for _, k := range keys {
			if !p.hasKey(k) {
				t.Fatalf("packet has no tag for a key: %s", raw)
			}
		}
		if p.hasKey(key(3)) {
			t.Fatalf("packet matches a key it was not made for: %s", raw)
		}
		if strings.Contains(string(raw), base64.StdEncoding.EncodeToString(key(1))) {
			t.Fatal("packet contains a key")
		}
	}
}

func b64(b []byte) string { return base64.StdEncoding.EncodeToString(b) }

// hostile returns packets a finder must ignore. Those that name a port use
// 666, so a finder that accepted one would return the wrong address.
func hostile(k []byte) [][]byte {
	nonce := bytes.Repeat([]byte{7}, nonceSize)
	good := b64(tag(k, nonce))
	id := b64(make([]byte, idSize))
	tooMany := make([]string, MaxKeys+1)
	for i := range tooMany {
		tooMany[i] = `"` + good + `"`
	}
	s := []string{
		``,
		`null`,
		`[]`,
		`"beam"`,
		`{`,
		`{}`,
		`{"beam":1}`,
		`{"beam":1,"port":666}`,
		`{"beam":2,"port":666,"code":42,"id":"` + id + `"}`,
		`{"beam":0,"port":666,"code":42,"id":"` + id + `"}`,
		`{"beam":1,"port":0,"code":42,"id":"` + id + `"}`,
		`{"beam":1,"port":-1,"code":42,"id":"` + id + `"}`,
		`{"beam":1,"port":65536,"code":42,"id":"` + id + `"}`,
		`{"beam":1,"port":666.5,"code":42,"id":"` + id + `"}`,
		`{"beam":1,"port":"666","code":42,"id":"` + id + `"}`,
		`{"beam":1,"port":666,"code":42}`,
		`{"beam":1,"port":666,"code":42,"id":"AAAA"}`,
		`{"beam":1,"port":666,"code":42,"id":"!!!"}`,
		`{"beam":1,"port":666,"code":42,"id":"` + id + `","extra":1}`,
		`{"beam":1,"port":666,"code":42,"id":"` + id + `"}x`,
		`{"beam":1,"port":666,"code":42,"id":"` + id + `"}{}`,
		`{"beam":1,"port":666,"code":42,"id":"` + id + `"}}`,
		`{"beam":1,"port":666,"code":42,"id":"` + id + `","tags":[]}`,
		`{"beam":1,"port":666,"code":42,"id":"` + id + `","nonce":"` + b64(nonce) + `","tags":["` + good + `"]}`,
		`{"beam":1,"port":666,"nonce":"` + b64(nonce) + `","tags":["` + good + `"],"id":"` + id + `"}`,
		`{"beam":1,"port":666,"nonce":"` + b64(nonce[:8]) + `","tags":["` + good + `"]}`,
		`{"beam":1,"port":666,"tags":["` + good + `"]}`,
		`{"beam":1,"port":666,"nonce":"` + b64(nonce) + `","tags":[]}`,
		`{"beam":1,"port":666,"nonce":"` + b64(nonce) + `","tags":["` + good + `",null]}`,
		`{"beam":1,"port":666,"nonce":"` + b64(nonce) + `","tags":["` + good + `","AAAA"]}`,
		`{"beam":1,"port":666,"nonce":"` + b64(nonce) + `","tags":[` + strings.Join(tooMany, ",") + `]}`,
		`{"beam":1,"port":666,"nonce":"` + b64(nonce) + `","tags":"` + good + `"}`,
		`{"beam":1,"port":666,"code":100000,"id":"` + id + `"}`,
		`{"beam":1,"port":666,"code":-42,"id":"` + id + `"}`,
		`{"beam":1,"port":666,"code":1e400,"id":"` + id + `"}`,
	}
	out := make([][]byte, 0, len(s)+2)
	for _, p := range s {
		out = append(out, []byte(p))
	}
	// Oversize: a valid packet padded with whitespace past the limit.
	pad := `{"beam":1,"port":666,"code":42,"id":"` + id + `"}`
	out = append(out, []byte(pad+strings.Repeat(" ", maxPacket)))
	out = append(out, bytes.Repeat([]byte{0xff}, 4000))
	return out
}

func TestParseRejectsHostile(t *testing.T) {
	for _, p := range hostile(key(1)) {
		if got, ok := parse(p); ok {
			t.Errorf("parse(%.80q) = %+v, want rejected", p, got)
		}
	}
}

func TestParseAccepts(t *testing.T) {
	id := b64(make([]byte, idSize))
	nonce := b64(make([]byte, nonceSize))
	tg := b64(make([]byte, tagSize))
	for _, s := range []string{
		`{"beam":1,"port":1,"code":1,"id":"` + id + `"}`,
		` {"port":65535, "beam":1, "id":"` + id + `", "code":99999} ` + "\n",
		`{"beam":1,"port":80,"nonce":"` + nonce + `","tags":["` + tg + `"]}`,
	} {
		if _, ok := parse([]byte(s)); !ok {
			t.Errorf("parse(%s) rejected a valid packet", s)
		}
	}
	// The announcer's own packets parse, even the largest.
	keys := make([][]byte, MaxKeys)
	for i := range keys {
		keys[i] = key(byte(i))
	}
	big := encodeMailbox(65535, keys)
	if len(big) > maxPacket {
		t.Fatalf("a packet with %d keys is %d bytes, over %d", MaxKeys, len(big), maxPacket)
	}
	if p, ok := parse(big); !ok || len(p.Tags) != MaxKeys || !p.hasKey(keys[5]) {
		t.Fatalf("parse rejected a full mailbox packet")
	}
	if p, ok := parse(encodeCode(65535, maxNameplate, make([]byte, idSize))); !ok || p.Code != maxNameplate {
		t.Fatalf("parse rejected a code packet")
	}
}

// spray sends packets to opts' port until ctx is done.
func spray(ctx context.Context, t *testing.T, opts Options, packets [][]byte) {
	c, err := net.ListenUDP("udp4", &net.UDPAddr{IP: localhost.AsSlice()})
	if err != nil {
		t.Error(err)
		return
	}
	defer c.Close()
	dst := netip.AddrPortFrom(localhost, uint16(opts.Port))
	for ctx.Err() == nil {
		for _, p := range packets {
			c.WriteToUDPAddrPort(p, dst)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestFindersIgnoreHostilePackets(t *testing.T) {
	k := key(1)
	for _, mailbox := range []bool{false, true} {
		t.Run(fmt.Sprint("mailbox=", mailbox), func(t *testing.T) {
			opts := loopback(t)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			var wg sync.WaitGroup
			defer wg.Wait()
			sctx, stop := context.WithCancel(ctx)
			defer stop()
			wg.Go(func() { spray(sctx, t, opts, hostile(k)) })
			// Start the real announcer only after the finder has had hostile
			// packets to chew on.
			wg.Go(func() {
				select {
				case <-time.After(200 * time.Millisecond):
				case <-sctx.Done():
					return
				}
				a := Announcement{Port: 51234, Nameplate: 42}
				if mailbox {
					a = Announcement{Port: 51234, Keys: [][]byte{k}}
				}
				if err := Announce(sctx, a, opts); !errors.Is(err, context.Canceled) {
					t.Errorf("Announce: %v", err)
				}
			})

			var got netip.AddrPort
			var err error
			if mailbox {
				got, err = FindMailbox(ctx, k, opts)
			} else {
				got, err = FindCode(ctx, 42, opts)
			}
			stop()
			if err != nil {
				t.Fatal(err)
			}
			if got.Port() != 51234 {
				t.Fatalf("finder returned %v, from a hostile packet", got)
			}
		})
	}
}

func TestCancelIsPrompt(t *testing.T) {
	opts := loopback(t)
	k := key(1)
	run := map[string]func(context.Context) error{
		"Announce": func(ctx context.Context) error {
			return Announce(ctx, Announcement{Port: 1, Keys: [][]byte{k}}, Options{Loopback: true, Port: opts.Port, Interval: time.Hour})
		},
		"FindCode": func(ctx context.Context) error {
			_, err := FindCode(ctx, 42, opts)
			return err
		},
		"FindMailbox": func(ctx context.Context) error {
			_, err := FindMailbox(ctx, k, opts)
			return err
		},
	}
	for name, f := range run {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			errc := make(chan error, 1)
			go func() { errc <- f(ctx) }()
			time.Sleep(50 * time.Millisecond)
			cancel()
			select {
			case err := <-errc:
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("got %v, want context.Canceled", err)
				}
			case <-time.After(time.Second):
				t.Fatal("did not return promptly after cancel")
			}
		})
	}
}

func TestCancelDuringAmbiguityWindow(t *testing.T) {
	opts := loopback(t)
	announce(t, Announcement{Port: 51234, Nameplate: 42}, opts)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	// The announcer sends every 20ms, so the first match comes well within
	// 50ms and the cancel lands inside the 300ms window.
	time.AfterFunc(100*time.Millisecond, cancel)
	if _, err := FindCode(ctx, 42, opts); !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v, want context.Canceled", err)
	}
}

func TestValidate(t *testing.T) {
	tooMany := make([][]byte, MaxKeys+1)
	for i := range tooMany {
		tooMany[i] = key(1)
	}
	for _, tc := range []struct {
		name string
		a    Announcement
		ok   bool
	}{
		{"code", Announcement{Port: 1, Nameplate: 1}, true},
		{"max code", Announcement{Port: 65535, Nameplate: maxNameplate}, true},
		{"keys", Announcement{Port: 80, Keys: [][]byte{key(1)}}, true},
		{"max keys", Announcement{Port: 80, Keys: tooMany[:MaxKeys]}, true},
		{"port 0", Announcement{Nameplate: 1}, false},
		{"port negative", Announcement{Port: -1, Nameplate: 1}, false},
		{"port too big", Announcement{Port: 65536, Nameplate: 1}, false},
		{"nameplate negative", Announcement{Port: 80, Nameplate: -1}, false},
		{"nameplate too big", Announcement{Port: 80, Nameplate: maxNameplate + 1}, false},
		{"neither", Announcement{Port: 80}, false},
		{"both", Announcement{Port: 80, Nameplate: 1, Keys: [][]byte{key(1)}}, false},
		{"too many keys", Announcement{Port: 80, Keys: tooMany}, false},
		{"short key", Announcement{Port: 80, Keys: [][]byte{key(1), make([]byte, 16)}}, false},
		{"long key", Announcement{Port: 80, Keys: [][]byte{make([]byte, 33)}}, false},
		{"nil key", Announcement{Port: 80, Keys: [][]byte{nil}}, false},
	} {
		if err := tc.a.Validate(); (err == nil) != tc.ok {
			t.Errorf("%s: Validate() = %v, want ok=%v", tc.name, err, tc.ok)
		}
		if !tc.ok {
			// Announce refuses it at once.
			if err := Announce(context.Background(), tc.a, Options{Loopback: true, Port: 1}); err == nil {
				t.Errorf("%s: Announce accepted an invalid announcement", tc.name)
			}
		}
	}
}

func TestBadArguments(t *testing.T) {
	ctx := context.Background()
	opts := Options{Loopback: true, Port: 1}
	for _, n := range []int{0, -1, maxNameplate + 1} {
		if _, err := FindCode(ctx, n, opts); err == nil {
			t.Errorf("FindCode accepted nameplate %d", n)
		}
	}
	for _, k := range [][]byte{nil, make([]byte, 16), make([]byte, 33)} {
		if _, err := FindMailbox(ctx, k, opts); err == nil {
			t.Errorf("FindMailbox accepted a %d-byte key", len(k))
		}
	}
	for _, p := range []int{-1, 65536} {
		bad := Options{Loopback: true, Port: p}
		if err := Announce(ctx, Announcement{Port: 80, Nameplate: 1}, bad); err == nil {
			t.Errorf("Announce accepted discovery port %d", p)
		}
		if _, err := FindCode(ctx, 1, bad); err == nil {
			t.Errorf("FindCode accepted discovery port %d", p)
		}
	}
}

func TestDefaultSchedule(t *testing.T) {
	var o Options
	if d := o.delay(0); d != 250*time.Millisecond {
		t.Errorf("early delay = %v", d)
	}
	if d := o.delay(3 * time.Second); d != time.Second {
		t.Errorf("late delay = %v", d)
	}
	o.Interval = 10 * time.Millisecond
	if d := o.delay(time.Hour); d != o.Interval {
		t.Errorf("fixed delay = %v", d)
	}
	if p, _ := (Options{}).port(); p != DefaultPort {
		t.Errorf("default port = %d", p)
	}
}

// TestRealNetwork announces and finds over the machine's real interfaces
// (multicast and broadcast). It skips where those are unavailable.
// TestRealNetwork announces on the machine's real interfaces, so it runs only
// when asked: BEAM_TEST_REAL_NETWORK=1 go test ./internal/signaling/lan.
func TestRealNetwork(t *testing.T) {
	if os.Getenv("BEAM_TEST_REAL_NETWORK") == "" {
		t.Skip("uses real network interfaces; set BEAM_TEST_REAL_NETWORK=1 to run")
	}
	ifs, err := interfaces()
	if err != nil || len(ifs) == 0 {
		t.Skip("no multicast-capable interface")
	}
	c, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4zero})
	if err != nil {
		t.Skip(err)
	}
	port := c.LocalAddr().(*net.UDPAddr).Port
	c.Close()
	opts := Options{Port: port, Interval: 50 * time.Millisecond}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	actx, stop := context.WithCancel(ctx)
	errc := make(chan error, 1)
	go func() { errc <- Announce(actx, Announcement{Port: 51234, Nameplate: 31337 % maxNameplate}, opts) }()
	got, err := FindCode(ctx, 31337%maxNameplate, opts)
	stop()
	if aerr := <-errc; !errors.Is(aerr, context.Canceled) && !errors.Is(aerr, context.DeadlineExceeded) {
		t.Skipf("cannot announce here: %v", aerr)
	}
	if errors.Is(err, context.DeadlineExceeded) {
		t.Skip("no announcement arrived; multicast and broadcast may be blocked here")
	}
	if err != nil {
		t.Skipf("cannot listen here: %v", err)
	}
	if got.Port() != 51234 {
		t.Fatalf("FindCode = %v, want port 51234", got)
	}
	local := false
	for _, ifi := range ifs {
		addrs, _ := ifi.Addrs()
		for _, a := range addrs {
			if n, ok := a.(*net.IPNet); ok && n.IP.Equal(got.Addr().AsSlice()) {
				local = true
			}
		}
	}
	if !local {
		t.Fatalf("FindCode = %v, not one of this machine's addresses", got)
	}
	t.Logf("found %v", got)
}

func FuzzParse(f *testing.F) {
	for _, p := range hostile(key(1)) {
		f.Add(p)
	}
	f.Add(encodeCode(51234, 42, make([]byte, idSize)))
	f.Add(encodeMailbox(51234, [][]byte{key(1), key(2)}))
	f.Fuzz(func(t *testing.T, b []byte) {
		p, ok := parse(b)
		if !ok {
			return
		}
		if len(b) > maxPacket || p.Beam != version || p.Port < 1 || p.Port > 65535 {
			t.Fatalf("parse accepted %q as %+v", b, p)
		}
		isCode := p.Code != 0
		isMailbox := p.Tags != nil
		if isCode == isMailbox || len(p.Tags) > MaxKeys {
			t.Fatalf("parse accepted %q as %+v", b, p)
		}
		p.hasKey(key(1)) // must not panic
		// What parse accepts survives re-encoding.
		again, err := json.Marshal(p)
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := parse(again); !ok {
			t.Fatalf("re-encoded %q does not parse", again)
		}
	})
}

// TestQueriesAnswered checks that a finder does not wait for the next
// scheduled announcement: its query makes the announcer repeat at once.
func TestQueriesAnswered(t *testing.T) {
	for _, mailbox := range []bool{false, true} {
		opts := loopback(t)
		opts.Interval = time.Hour // only the first round, and answers to queries
		a := Announcement{Port: 51234, Nameplate: 42}
		if mailbox {
			a = Announcement{Port: 51234, Keys: [][]byte{key(1)}}
		}
		announce(t, a, opts)
		time.Sleep(50 * time.Millisecond) // the first round has gone unheard

		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		start := time.Now()
		var err error
		if mailbox {
			_, err = FindMailbox(ctx, key(1), opts)
		} else {
			_, err = FindCode(ctx, 42, opts)
		}
		cancel()
		if err != nil {
			t.Fatalf("mailbox %v: %v", mailbox, err)
		}
		// The first query arrives within queryGap of the first round, so it
		// is answered when the gap ends, not left to the finder's retry at
		// 500ms. A code also waits out the ambiguity window.
		limit := queryGap + 250*time.Millisecond
		if !mailbox {
			limit += ambiguityWindow
		}
		if took := time.Since(start); took > limit {
			t.Errorf("mailbox %v: found after %v, want under %v", mailbox, took, limit)
		}
	}
}

// TestQueriesRateLimited checks that a flood of queries gets at most one
// extra round of announcements per queryGap.
func TestQueriesRateLimited(t *testing.T) {
	opts := loopback(t)
	opts.Interval = time.Hour
	l, err := listen(context.Background(), opts) // count what is announced
	if err != nil {
		t.Fatal(err)
	}
	defer l.close()
	announce(t, Announcement{Port: 51234, Nameplate: 42}, opts)

	qport, _ := opts.queryPort()
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	sprayed := make(chan struct{})
	go func() {
		defer close(sprayed)
		spray(ctx, t, Options{Loopback: true, Port: qport}, [][]byte{encodeQuery()})
	}()
	defer func() { <-sprayed }()
	rounds := 0
	for {
		rctx, rcancel := context.WithTimeout(context.Background(), 700*time.Millisecond)
		_ = l.conn.SetReadDeadline(time.Now().Add(700 * time.Millisecond))
		p, _, err := l.next(rctx)
		rcancel()
		if err != nil {
			break
		}
		if p.Code == 42 {
			rounds++
		}
	}
	// The first round, then at most one answer per queryGap (200ms) of the
	// 500ms flood.
	if rounds < 2 || rounds > 5 {
		t.Errorf("%d rounds announced during a 500ms query flood", rounds)
	}
}

func TestParseQueries(t *testing.T) {
	if p, ok := parse(encodeQuery()); !ok || !p.Query {
		t.Fatalf("parse rejected a query: %s", encodeQuery())
	}
	for _, s := range []string{
		`{"beam":1,"query":true,"port":80}`,
		`{"beam":1,"query":true,"code":42}`,
		`{"beam":2,"query":true}`,
		`{"beam":1,"query":true,"tags":[]}`,
	} {
		if _, ok := parse([]byte(s)); ok {
			t.Errorf("parse(%s) accepted a malformed query", s)
		}
	}
}

func TestQueryPortChecks(t *testing.T) {
	ctx := context.Background()
	if _, err := FindCode(ctx, 1, Options{Loopback: true, Port: 1234, QueryPort: 70000}); err == nil {
		t.Error("an out-of-range query port was accepted")
	}
	if _, err := (Options{Loopback: true, Port: 1234, QueryPort: 1234}).queryPort(); err == nil {
		t.Error("a loopback query port equal to the discovery port was accepted")
	}
	if _, err := (Options{Loopback: true, Port: 1234}).queryPort(); err == nil {
		t.Error("loopback mode without a query port should have queries off")
	}
	if p, err := (Options{}).queryPort(); err != nil || p != DefaultPort {
		t.Errorf("default query port = %d, %v", p, err)
	}
}
