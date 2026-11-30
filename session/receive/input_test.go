package receive

import (
	"io"
	"strings"
	"testing"

	"github.com/afsan7/beam/lib"
	"github.com/pion/webrtc/v3"
)

func TestSessionSharesBufferedInputAcrossSDPAndConsent(t *testing.T) {
	wantOffer := webrtc.SessionDescription{Type: webrtc.SDPTypeOffer, SDP: "v=0\r\n"}
	encoded, err := lib.Encode(wantOffer)
	if err != nil {
		t.Fatal(err)
	}

	// The underlying reader can prefetch consent while the SDP prompt reads its
	// line. Session input must keep those bytes available to the consent prompt.
	session := NewSession(t.TempDir(), strings.NewReader(encoded+"\nyes\nno"))
	gotOffer, err := lib.SDPPrompt(session.input)
	if err != nil {
		t.Fatalf("read offer: %v", err)
	}
	if gotOffer != wantOffer {
		t.Fatalf("offer = %#v, want %#v", gotOffer, wantOffer)
	}

	accepted, err := promptConsent(io.Discard, session.input, 1)
	if err != nil || !accepted {
		t.Fatalf("first consent = %t, %v; want accepted", accepted, err)
	}
	accepted, err = promptConsent(io.Discard, session.input, 1)
	if err != nil || accepted {
		t.Fatalf("second consent = %t, %v; want rejected", accepted, err)
	}
	accepted, err = promptConsent(io.Discard, session.input, 1)
	if err != nil || accepted {
		t.Fatalf("EOF consent = %t, %v; want clean rejection", accepted, err)
	}
}
