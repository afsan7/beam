// Package memory provides an in-process signaling pair for tests.
package memory

import (
	"context"

	"github.com/pion/webrtc/v4"
)

// End is one side of an in-memory signaling pair.
type End struct {
	in  <-chan webrtc.SessionDescription
	out chan<- webrtc.SessionDescription
}

// Pair returns two connected ends: what one sends, the other receives.
func Pair() (*End, *End) {
	ab := make(chan webrtc.SessionDescription, 1)
	ba := make(chan webrtc.SessionDescription, 1)
	return &End{in: ba, out: ab}, &End{in: ab, out: ba}
}

// Send delivers desc to the other end.
func (e *End) Send(ctx context.Context, desc webrtc.SessionDescription) error {
	select {
	case e.out <- desc:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Receive waits for the other end's description.
func (e *End) Receive(ctx context.Context) (webrtc.SessionDescription, error) {
	select {
	case desc := <-e.in:
		return desc, nil
	case <-ctx.Done():
		return webrtc.SessionDescription{}, ctx.Err()
	}
}
