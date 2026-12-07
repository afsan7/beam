// Package memory provides an in-process signaling pair for tests. It
// trickles candidates (see transfer.Trickler); wrap an End in a type with
// only Send and Receive to test signaling without trickle.
package memory

import (
	"context"
	"errors"

	"github.com/pion/webrtc/v4"
)

// item is one message: a description, or a batch of candidates.
type item struct {
	desc       *webrtc.SessionDescription
	candidates []string
	last       bool
}

// End is one side of an in-memory signaling pair.
type End struct {
	in  <-chan item
	out chan<- item
}

// Pair returns two connected ends: what one sends, the other receives.
func Pair() (*End, *End) {
	ab := make(chan item, 64)
	ba := make(chan item, 64)
	return &End{in: ba, out: ab}, &End{in: ab, out: ba}
}

var errOrder = errors.New("memory signaling: message out of order")

func (e *End) send(ctx context.Context, it item) error {
	select {
	case e.out <- it:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (e *End) recv(ctx context.Context) (item, error) {
	select {
	case it := <-e.in:
		return it, nil
	case <-ctx.Done():
		return item{}, ctx.Err()
	}
}

// Send delivers desc to the other end.
func (e *End) Send(ctx context.Context, desc webrtc.SessionDescription) error {
	return e.send(ctx, item{desc: &desc})
}

// Receive waits for the other end's description.
func (e *End) Receive(ctx context.Context) (webrtc.SessionDescription, error) {
	it, err := e.recv(ctx)
	if err != nil {
		return webrtc.SessionDescription{}, err
	}
	if it.desc == nil {
		return webrtc.SessionDescription{}, errOrder
	}
	return *it.desc, nil
}

// SendCandidates delivers candidates found after the description.
func (e *End) SendCandidates(ctx context.Context, candidates []string, last bool) error {
	return e.send(ctx, item{candidates: append([]string(nil), candidates...), last: last})
}

// ReceiveCandidates waits for the other end's next candidates.
func (e *End) ReceiveCandidates(ctx context.Context) ([]string, bool, error) {
	it, err := e.recv(ctx)
	if err != nil {
		return nil, false, err
	}
	if it.desc != nil {
		return nil, false, errOrder
	}
	return it.candidates, it.last, nil
}
