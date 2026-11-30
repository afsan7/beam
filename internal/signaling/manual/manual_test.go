package manual

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/afsan7/beam/internal/lineinput"
	"github.com/pion/webrtc/v4"
)

func gzipBase64(t *testing.T, data []byte) string {
	t.Helper()
	return gzipBase64Level(t, data, gzip.DefaultCompression)
}

func gzipBase64Level(t *testing.T, data []byte, level int) string {
	t.Helper()
	var compressed bytes.Buffer
	writer, err := gzip.NewWriterLevel(&compressed, level)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := writer.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	return base64.StdEncoding.EncodeToString(compressed.Bytes())
}

func TestEncodeDecodeRoundTrip(t *testing.T) {
	want := webrtc.SessionDescription{Type: webrtc.SDPTypeOffer, SDP: "v=0\r\n"}
	encoded, err := Encode(want)
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	var got webrtc.SessionDescription
	if err := Decode(encoded, &got); err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if got != want {
		t.Fatalf("round trip mismatch: got %#v, want %#v", got, want)
	}
}

func TestDecodeRejectsMalformedSDP(t *testing.T) {
	validJSON, err := json.Marshal(webrtc.SessionDescription{Type: webrtc.SDPTypeOffer})
	if err != nil {
		t.Fatal(err)
	}
	validGzip, err := base64.StdEncoding.DecodeString(gzipBase64(t, validJSON))
	if err != nil {
		t.Fatal(err)
	}

	truncated := append([]byte(nil), validGzip[:len(validGzip)-2]...)
	corrupt := append([]byte(nil), validGzip...)
	corrupt[len(corrupt)-8] ^= 0xff // gzip CRC32

	tests := []struct {
		name string
		data string
	}{
		{name: "invalid base64", data: "%%%"},
		{name: "non gzip", data: base64.StdEncoding.EncodeToString([]byte("not gzip"))},
		{name: "truncated gzip", data: base64.StdEncoding.EncodeToString(truncated)},
		{name: "bad gzip checksum", data: base64.StdEncoding.EncodeToString(corrupt)},
		{name: "invalid JSON", data: gzipBase64(t, []byte("{"))},
		{name: "invalid target", data: gzipBase64(t, validJSON)},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var target interface{}
			if test.name == "invalid target" {
				var targetInt int
				target = &targetInt
			} else {
				target = &webrtc.SessionDescription{}
			}
			if err := Decode(test.data, target); err == nil {
				t.Fatal("Decode unexpectedly succeeded")
			}
		})
	}
}

func TestDecodeLimitsEncodedAndExpandedInput(t *testing.T) {
	encodedJSON := append([]byte(`{"p":"`), bytes.Repeat([]byte("x"), MaxEncodedSDPSize)...)
	encodedJSON = append(encodedJSON, []byte(`"}`)...)
	encoded := gzipBase64Level(t, encodedJSON, gzip.NoCompression)
	if len(encoded) <= MaxEncodedSDPSize {
		t.Fatalf("test fixture encoded to %d bytes, want more than %d", len(encoded), MaxEncodedSDPSize)
	}
	var object map[string]string
	if err := Decode(encoded, &object); err == nil || !strings.Contains(err.Error(), "encoded SDP exceeds") {
		t.Fatalf("Decode oversized valid encoded input error = %v, want encoded size limit", err)
	}

	expanded := append([]byte(`{"p":""}`), bytes.Repeat([]byte(" "), MaxDecodedSDPSize+1-len(`{"p":""}`))...)
	if err := Decode(gzipBase64(t, expanded), &object); err == nil || !strings.Contains(err.Error(), "decompressed SDP exceeds") {
		t.Fatalf("Decode oversized valid JSON error = %v, want decompressed size limit", err)
	}

	exact := append([]byte(`{"p":""}`), bytes.Repeat([]byte(" "), MaxDecodedSDPSize-len(`{"p":""}`))...)
	if err := Decode(gzipBase64(t, exact), &object); err != nil {
		t.Fatalf("Decode exact decoded-size limit: %v", err)
	}
}

func TestEncodeRejectsOversizedInputs(t *testing.T) {
	if _, err := Encode(strings.Repeat("x", MaxDecodedSDPSize)); err == nil || !strings.Contains(err.Error(), "SDP JSON exceeds") {
		t.Fatalf("Encode oversized JSON error = %v, want JSON size limit", err)
	}

	const jsonOverhead = len(`{"p":""}`)
	want := map[string]string{"p": strings.Repeat("x", MaxDecodedSDPSize-jsonOverhead)}
	serialized, err := json.Marshal(want)
	if err != nil {
		t.Fatal(err)
	}
	if len(serialized) != MaxDecodedSDPSize {
		t.Fatalf("exact-limit fixture has %d JSON bytes, want %d", len(serialized), MaxDecodedSDPSize)
	}
	encoded, err := Encode(want)
	if err != nil {
		t.Fatalf("Encode exact decoded-size limit: %v", err)
	}
	var got map[string]string
	if err := Decode(encoded, &got); err != nil {
		t.Fatalf("Decode exact decoded-size Encode output: %v", err)
	}
	if got["p"] != want["p"] {
		t.Fatal("exact decoded-size Encode round trip changed the payload")
	}

	randomPayload := make([]byte, MaxEncodedSDPSize)
	if _, err := rand.Read(randomPayload); err != nil {
		t.Fatal(err)
	}
	if _, err := Encode(randomPayload); err == nil || !strings.Contains(err.Error(), "encoded SDP exceeds") {
		t.Fatalf("Encode oversized encoded output error = %v, want encoded size limit", err)
	}
}

func TestSignalerSendWritesOneLine(t *testing.T) {
	var out, prompt bytes.Buffer
	s := &Signaler{Out: &out, Prompt: &prompt, Peer: "receiver"}
	desc := webrtc.SessionDescription{Type: webrtc.SDPTypeOffer, SDP: "v=0\r\n"}
	if err := s.Send(context.Background(), desc); err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSuffix(out.String(), "\n"), "\n")
	if len(lines) != 1 {
		t.Fatalf("stdout has %d lines, want exactly the encoded offer: %q", len(lines), out.String())
	}
	var got webrtc.SessionDescription
	if err := Decode(lines[0], &got); err != nil || got != desc {
		t.Fatalf("stdout line decodes to %#v, %v", got, err)
	}
	if !strings.Contains(prompt.String(), "receiver") {
		t.Fatalf("prompt does not name the peer: %q", prompt.String())
	}
}

func TestSignalerReceiveRetriesBadAndWrongTypeLines(t *testing.T) {
	answer := webrtc.SessionDescription{Type: webrtc.SDPTypeAnswer, SDP: "v=0\r\n"}
	offer := webrtc.SessionDescription{Type: webrtc.SDPTypeOffer, SDP: "v=0\r\n"}
	encAnswer, _ := Encode(answer)
	encOffer, _ := Encode(offer)
	var prompt bytes.Buffer
	s := &Signaler{
		Input:  lineinput.New(strings.NewReader("\n  \nnot-sdp\n" + encOffer + "\n  " + encAnswer + "  \n")),
		Prompt: &prompt,
		Peer:   "receiver",
	}
	got, err := s.Receive(context.Background())
	if err != nil || got != answer {
		t.Fatalf("Receive = %#v, %v", got, err)
	}
	if c := strings.Count(prompt.String(), "Paste it again"); c != 2 {
		t.Fatalf("reprompted %d times, want 2: %q", c, prompt.String())
	}
}

func TestSignalerReceiveEOFAndCancel(t *testing.T) {
	s := &Signaler{Input: lineinput.New(strings.NewReader("garbage\n")), Prompt: io.Discard, Peer: "sender"}
	if _, err := s.Receive(context.Background()); err == nil || !strings.Contains(err.Error(), "input closed") {
		t.Fatalf("EOF error = %v", err)
	}

	pr, pw := io.Pipe()
	defer pw.Close()
	s = &Signaler{Input: lineinput.New(pr), Prompt: io.Discard, Peer: "sender"}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := s.Receive(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled Receive = %v", err)
	}
}
