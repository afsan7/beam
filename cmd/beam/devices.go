package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/afsan7/beam/internal/devices"
	"github.com/afsan7/beam/internal/netconfig"
	"github.com/afsan7/beam/internal/protocol"
	"github.com/afsan7/beam/internal/signaling/lan"
	"github.com/afsan7/beam/internal/signaling/rendezvous"
)

// This file holds pairing codes on the local network (when no pairing server
// is set) and saved devices: beam pair, beam devices, send --to, and
// receive --from / --inbox.

// deviceWait bounds how long send --to waits for its device to show up.
const deviceWait = 10 * time.Minute

// codeHost is an open pairing code, on a pairing server or on a pairing
// server this process runs for the local network.
type codeHost struct {
	*rendezvous.Host
	local *rendezvous.Local // nil with a pairing server
	stop  context.CancelFunc
	wg    sync.WaitGroup
}

// openCode opens a pairing code: on the pairing server if one is set,
// otherwise on the local network.
func (e *env) openCode(ctx context.Context, c *common, server string) (*codeHost, error) {
	if server != "" {
		host, err := openCode(ctx, server, c.connectTimeout)
		if err != nil {
			return nil, err
		}
		return &codeHost{Host: host, stop: func() {}}, nil
	}
	local, err := rendezvous.Listen(":0")
	if err != nil {
		return nil, err
	}
	host, err := openCode(ctx, local.Addr(), c.connectTimeout)
	if err != nil {
		local.Close()
		return nil, err
	}
	actx, stop := context.WithCancel(ctx)
	an, err := lan.Start(actx, lan.Announcement{Port: local.Port(), Nameplate: host.Nameplate()}, e.lan)
	if err != nil {
		stop()
		host.Close()
		local.Close()
		return nil, fmt.Errorf("%w; the code would not reach the other computer (use a pairing server with --server, or --manual to copy and paste)", err)
	}
	h := &codeHost{Host: host, local: local, stop: stop}
	h.wg.Add(2)
	go func() {
		defer h.wg.Done()
		_ = an.Wait()
	}()
	go func() {
		defer h.wg.Done()
		_, _ = host.Wait(actx)
		stop() // paired (or failed): the code is spent, stop announcing it
	}()
	return h, nil
}

// Close withdraws the code and stops the local server.
func (h *codeHost) Close() {
	h.stop()
	h.Host.Close()
	h.wg.Wait()
	if h.local != nil {
		h.local.Close()
	}
}

// joinedCode is a joined pairing code and, on the local network, nothing
// else to clean up: the server runs on the other computer.
func (e *env) joinCode(ctx context.Context, c *common, server, code string) (*rendezvous.Channel, error) {
	if server != "" {
		return joinCode(ctx, server, code, c.connectTimeout)
	}
	_, nameplate, err := rendezvous.ParseCode(code)
	if err != nil {
		return nil, err
	}
	timeout := max(c.connectTimeout, minJoin)
	fctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	addr, err := lan.FindCode(fctx, nameplate, e.lan)
	if timedOut(ctx, fctx, err) {
		return nil, fmt.Errorf("no sender with code %d on this network within %s: is the other computer on the same network? If not, use a pairing server (--server) or copy and paste (--manual)", nameplate, timeout)
	}
	if err != nil {
		return nil, err
	}
	return joinCode(ctx, "ws://"+addr.String(), code, c.connectTimeout)
}

// codeHint says where a code works.
func codeHint(server string) string {
	if server != "" {
		return "with the same pairing server"
	}
	return "on the same network"
}

// devicesDir is where saved devices are kept: beside the config file.
func (e *env) devicesDir() (string, error) {
	if e.devices != "" {
		return e.devices, nil
	}
	p, err := netconfig.DefaultPath()
	if err != nil {
		return "", fmt.Errorf("saved devices need a config directory: %w", err)
	}
	return filepath.Dir(p), nil
}

func (e *env) loadDevices() (*devices.Store, error) {
	dir, err := e.devicesDir()
	if err != nil {
		return nil, err
	}
	s, err := devices.Load(dir)
	if err != nil {
		return nil, err
	}
	for _, w := range s.Warnings() {
		fmt.Fprintf(e.stderr, "warning: %s\n", protocol.SanitizeText(w))
	}
	return s, nil
}

// device looks up a saved device for --to or --from.
func (e *env) device(name string) (devices.Device, error) {
	s, err := e.loadDevices()
	if err != nil {
		return devices.Device{}, err
	}
	d, ok := s.Get(name)
	if !ok {
		return d, inputf("no saved device named %q ('beam devices' lists them; 'beam pair' adds one)", name)
	}
	return d, nil
}

// pair runs beam pair: one side opens a code, the other joins it, and each
// saves the other under a name.
type pairOpts struct {
	c        common
	name, as string
	qr       bool
}

func (o *pairOpts) register(fs *flag.FlagSet) {
	o.c.register(fs)
	fs.StringVar(&o.name, "name", devices.DefaultName(), "`name` this computer offers the other one")
	fs.StringVar(&o.as, "as", "", "`name` to save the other computer under (default: the name it offers)")
	fs.BoolVar(&o.qr, "qr", false, "also show the pair command as a QR code")
}

func (e *env) pair(ctx context.Context, args []string) error {
	fs := e.newFlagSet("pair")
	var o pairOpts
	o.register(fs)
	c, name, as := &o.c, &o.name, &o.as
	rest, err := parseInterspersed(fs, args)
	if err != nil {
		return err
	}
	if len(rest) > 1 {
		return usagef("pair: unexpected argument %q", rest[1])
	}
	if err := c.checkTimeouts(); err != nil {
		return err
	}
	if o.qr && (len(rest) == 1 || c.json || c.quiet) {
		return usagef("pair: --qr draws a new code for people, so it does not go with a code, --json, or --quiet")
	}
	offer := devices.SuggestName(*name)
	if *as != "" {
		if err := devices.ValidName(*as); err != nil {
			return inputf("pair: --as: %v", err)
		}
	}
	code := ""
	if len(rest) == 1 {
		if code, _, err = rendezvous.ParseCode(rest[0]); err != nil {
			return inputf("pair: %v", err)
		}
	}
	// Fail early, before involving the other side.
	store, err := e.loadDevices()
	if err != nil {
		return err
	}
	if len(store.List()) >= devices.MaxDevices {
		return fmt.Errorf("%w (at most %d); remove one with 'beam devices remove NAME' first", devices.ErrFull, devices.MaxDevices)
	}
	l, err := e.loadNetwork(&c.net)
	if err != nil {
		return err
	}
	server := ""
	if usePairing, err := pairing(c, l); err != nil {
		return err
	} else if usePairing {
		server = l.Server
	}

	var ch *rendezvous.Channel
	if code == "" {
		host, err := e.openCode(ctx, c, server)
		if err != nil {
			return err
		}
		defer host.Close()
		jsonCode := func(code string) error { return e.stdoutJSON("code", "code", code) }
		if err := e.showCode(c, jsonCode, "pair", host.Code(), server, o.qr); err != nil {
			return err
		}
		ch, err = host.Wait(ctx)
		if err != nil {
			return err
		}
	} else {
		ch, err = e.joinCode(ctx, c, server, code)
		if err != nil {
			return err
		}
	}
	defer ch.Close()
	nctx, cancel := context.WithTimeout(ctx, c.connectTimeout)
	defer cancel()
	theirs, err := ch.ExchangeNames(nctx, offer)
	if err != nil {
		return err
	}
	save := *as
	if save == "" {
		save = devices.SuggestName(theirs)
	}
	// Keep the pairing only if both sides saved it; otherwise one side would
	// wait for a device that never comes.
	saved, addErr := store.Add(save, ch.PairingSecret(), code == "")
	peerSaved, err := ch.ExchangeSaved(nctx, addErr == nil)
	switch {
	case addErr != nil:
		return fmt.Errorf("could not save the other computer: %w", addErr)
	case err != nil || !peerSaved:
		if rmErr := store.Remove(saved); rmErr != nil {
			fmt.Fprintf(e.stderr, "warning: could not undo saving %s: %s\n", saved, protocol.SanitizeText(rmErr.Error()))
		}
		if err != nil {
			// The other side may have heard that this one saved it before
			// the connection broke, and kept the pairing.
			return fmt.Errorf("pairing did not complete (%w); if the other computer lists this one in 'beam devices', remove it there and pair again", err)
		}
		return errors.New("the other computer could not save this one, so neither keeps the pairing (see the message there)")
	}
	if c.json {
		return e.stdoutJSON("paired", "device", saved)
	}
	if !c.quiet {
		fmt.Fprintf(e.stderr, "Paired with %s, saved as %q. From now on:\n\n    beam send --to %s <files>\n    beam receive --from %s    (or beam inbox)\n\n", protocol.SanitizeText(theirs), saved, saved, saved)
	}
	return nil
}

// stdoutJSON writes one JSON event for scripts, such as
// {"event":"paired","device":"laptop"}.
func (e *env) stdoutJSON(event, key, value string) error {
	data, err := json.Marshal(map[string]string{"event": event, key: value})
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(e.stdout, "%s\n", data)
	return err
}

type devicesOpts struct{ json bool }

func (o *devicesOpts) register(fs *flag.FlagSet) {
	fs.BoolVar(&o.json, "json", false, "list devices as a JSON array on stdout")
}

// devicesCmd runs beam devices: list, remove, rename.
func (e *env) devicesCmd(args []string) error {
	fs := e.newFlagSet("devices")
	var o devicesOpts
	o.register(fs)
	rest, err := parseInterspersed(fs, args)
	if err != nil {
		return err
	}
	store, err := e.loadDevices()
	if err != nil {
		return err
	}
	if o.json && len(rest) > 0 && rest[0] != "list" {
		return usagef("devices: --json only applies to listing")
	}
	switch {
	case len(rest) == 0 || (len(rest) == 1 && rest[0] == "list"):
		list := store.List()
		if o.json {
			return e.devicesJSON(list)
		}
		if len(list) == 0 {
			fmt.Fprintln(e.stderr, "No saved devices. Pair one with 'beam pair'.")
			return nil
		}
		for _, d := range list {
			fmt.Fprintf(e.stdout, "%-40s paired %s\n", d.Name, d.Added.Local().Format(time.DateOnly))
		}
		return nil
	case len(rest) == 2 && rest[0] == "remove":
		if err := store.Remove(rest[1]); errors.Is(err, devices.ErrNotFound) {
			return inputf("devices: no saved device named %q", rest[1])
		} else if err != nil {
			return err
		}
		fmt.Fprintf(e.stderr, "Forgot %s.\n", rest[1])
		return nil
	case len(rest) == 3 && rest[0] == "rename":
		if err := devices.ValidName(rest[2]); err != nil {
			return inputf("devices: %v", err)
		}
		if err := store.Rename(rest[1], rest[2]); errors.Is(err, devices.ErrNotFound) {
			return inputf("devices: no saved device named %q", rest[1])
		} else if err != nil {
			return err
		}
		fmt.Fprintf(e.stderr, "Renamed %s to %s.\n", rest[1], rest[2])
		return nil
	}
	return usagef("devices: expected no arguments, 'remove NAME', or 'rename OLD NEW'")
}

// devicesJSON lists saved devices for scripts: names and when they were
// paired, never their secrets.
func (e *env) devicesJSON(list []devices.Device) error {
	type entry struct {
		Name   string    `json:"name"`
		Paired time.Time `json:"paired"`
	}
	out := make([]entry, 0, len(list))
	for _, d := range list {
		out = append(out, entry{d.Name, d.Added.UTC()})
	}
	data, err := json.Marshal(out)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(e.stdout, "%s\n", data)
	return err
}

// meetTo finds device d for send --to: through the pairing server, or by
// looking for it on the local network, where the receiving side waits. It
// keeps trying until d is ready for this transfer or deviceWait runs out.
func (e *env) meetTo(ctx context.Context, c *common, server string, d devices.Device) (*rendezvous.Channel, error) {
	wctx, cancel := context.WithTimeout(ctx, deviceWait)
	defer cancel()
	route := d.ToDevice()
	hinted := false
	hint := func() {
		if !c.quiet && !hinted {
			fmt.Fprintf(e.stderr, "Waiting for %s. On it, run:\n\n    beam inbox\n\n", d.Name)
		}
		hinted = true
	}
	if server == "" {
		hint() // looking on the local network is waiting from the start
	}
	var last error
	for {
		ch, err := e.meetOnce(wctx, server, route, d, hint)
		if err == nil {
			// The device tells us whether it takes this transfer or is
			// busy with another one that arrived at the same moment.
			rctx, rcancel := context.WithTimeout(wctx, c.connectTimeout)
			err = ch.AwaitReady(rctx)
			rcancel()
			if err == nil {
				return ch, nil
			}
			ch.Close()
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if wctx.Err() != nil {
			break
		}
		switch {
		case server == "":
			// On the local network, an announcement may be from a moment
			// ago, or replayed by someone else: look again whatever failed.
		case errors.Is(err, rendezvous.ErrWaitExpired), errors.Is(err, rendezvous.ErrNotWaiting), errors.Is(err, rendezvous.ErrBusy):
		default:
			return nil, err
		}
		if errors.Is(err, rendezvous.ErrBusy) && !errors.Is(last, rendezvous.ErrBusy) && !c.quiet {
			fmt.Fprintf(e.stderr, "%s is busy with another transfer; waiting.\n", d.Name)
		}
		last = err
		select {
		case <-wctx.Done():
		case <-time.After(time.Second):
		}
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if last != nil {
		return nil, fmt.Errorf("%s did not show up within %s (last attempt: %w)", d.Name, deviceWait, last)
	}
	return nil, fmt.Errorf("%s did not show up within %s", d.Name, deviceWait)
}

// meetOnce makes one attempt to meet d on route as its sender.
func (e *env) meetOnce(ctx context.Context, server string, route devices.Route, d devices.Device, hint func()) (*rendezvous.Channel, error) {
	if server != "" {
		return rendezvous.Meet(ctx, server, route.Mailbox, d.Secret, true, hint)
	}
	addr, err := lan.FindMailbox(ctx, route.Key, e.lan)
	if err != nil {
		return nil, err
	}
	mailbox := devices.LocalMailbox(route.Key, int(addr.Port()))
	return rendezvous.Meet(ctx, "ws://"+addr.String(), mailbox, d.Secret, true, nil)
}

// meeting is a channel to one of the saved devices, found by meetFrom.
type meeting struct {
	ch     *rendezvous.Channel
	device devices.Device
	local  *rendezvous.Local
}

func (m *meeting) Close() {
	m.ch.Close()
	if m.local != nil {
		m.local.Close()
	}
}

// meetFrom waits for whichever of devs comes first, for receive --from and
// --inbox: at each pair's mailbox on the pairing server, or on a local
// server announced to the network. With retry, a device whose wait fails is
// waited for again (with a growing delay) rather than given up on.
func (e *env) meetFrom(ctx context.Context, server string, devs []devices.Device, retry bool) (*meeting, error) {
	mctx, cancel := context.WithCancel(ctx)
	defer cancel()
	addr := server
	var local *rendezvous.Local
	if server == "" {
		var err error
		if local, err = rendezvous.Listen(":0"); err != nil {
			return nil, err
		}
		addr = local.Addr()
	}
	type result struct {
		ch  *rendezvous.Channel
		dev devices.Device
		err error
	}
	results := make(chan result, len(devs))
	for _, d := range devs {
		route := d.FromDevice()
		mailbox := route.Mailbox
		if local != nil {
			mailbox = devices.LocalMailbox(route.Key, local.Port())
		}
		go func() {
			ch, err := e.waitFor(mctx, addr, mailbox, d, retry)
			results <- result{ch, d, err}
		}()
	}
	var an *lan.Announcer
	if local != nil {
		keys := make([][]byte, len(devs))
		for i, d := range devs {
			keys[i] = d.FromDevice().Key
		}
		var err error
		if an, err = lan.Start(mctx, lan.Announcement{Port: local.Port(), Keys: keys}, e.lan); err != nil {
			cancel()
			for range devs {
				<-results
			}
			local.Close()
			return nil, fmt.Errorf("%w (use a pairing server with --server)", err)
		}
	}

	var won *meeting
	var firstErr error
	for range devs {
		r := <-results
		switch {
		case r.err == nil && won == nil:
			won = &meeting{ch: r.ch, device: r.dev, local: local}
			cancel() // the others stop waiting, and announcing stops
		case r.err == nil:
			// Two arrived at once: serve one, and tell the other to wait.
			bctx, bcancel := context.WithTimeout(ctx, 5*time.Second)
			_ = r.ch.SendReady(bctx, false)
			bcancel()
			r.ch.Close()
		case firstErr == nil && mctx.Err() == nil:
			firstErr = r.err
			cancel() // without retry, one failure ends the wait
		}
	}
	cancel()
	if an != nil {
		_ = an.Wait()
	}
	if won != nil {
		rctx, rcancel := context.WithTimeout(ctx, 10*time.Second)
		err := won.ch.SendReady(rctx, true)
		rcancel()
		if err == nil {
			return won, nil
		}
		won.Close()
		if ctx.Err() == nil {
			return nil, err
		}
		return nil, ctx.Err()
	}
	if local != nil {
		local.Close()
	}
	if ctx.Err() != nil || firstErr == nil {
		return nil, ctx.Err()
	}
	return nil, firstErr
}

// waitFor waits at mailbox for device d until it arrives or ctx ends. A wait
// the server ends after its time limit is simply started again. With retry,
// any other failure is reported once and retried, waiting longer each time.
func (e *env) waitFor(ctx context.Context, addr, mailbox string, d devices.Device, retry bool) (*rendezvous.Channel, error) {
	delay, reported := time.Second, false
	for {
		ch, err := rendezvous.Meet(ctx, addr, mailbox, d.Secret, false, nil)
		switch {
		case err == nil:
			return ch, nil
		case ctx.Err() != nil:
			return nil, ctx.Err()
		case errors.Is(err, rendezvous.ErrWaitExpired):
			continue
		case !retry:
			return nil, err
		}
		if !reported {
			fmt.Fprintf(e.stderr, "beam: waiting for %s: %s (retrying)\n", d.Name, protocol.SanitizeText(err.Error()))
			reported = true
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(delay):
		}
		delay = min(2*delay, 30*time.Second)
	}
}

// deviceNames lists devs for a message.
func deviceNames(devs []devices.Device) string {
	names := make([]string, len(devs))
	for i, d := range devs {
		names[i] = d.Name
	}
	return strings.Join(names, ", ")
}
