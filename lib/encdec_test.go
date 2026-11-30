package lib

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/pion/webrtc/v3"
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

func TestReadSDPHandlesEOFAndFinalLine(t *testing.T) {
	for _, input := range []string{"", " \t\r\n  "} {
		got, err := ReadSDP(bufio.NewReader(strings.NewReader(input)))
		if got != "" || !errors.Is(err, io.EOF) {
			t.Fatalf("ReadSDP(%q) = %q, %v; want empty, EOF", input, got, err)
		}
	}

	got, err := ReadSDP(bufio.NewReader(strings.NewReader("  answer  ")))
	if err != nil || got != "answer" {
		t.Fatalf("final unterminated line = %q, %v; want answer, nil", got, err)
	}
}

type failingReader struct{ err error }

func (r failingReader) Read([]byte) (int, error) { return 0, r.err }

type terminalWhitespaceReader struct{ reads int }

func (r *terminalWhitespaceReader) Read(p []byte) (int, error) {
	r.reads++
	if r.reads > 1 {
		panic("reader called again after terminal whitespace EOF")
	}
	return copy(p, " \t"), io.EOF
}

func TestReadSDPWhitespaceEOFReturnsImmediately(t *testing.T) {
	reader := &terminalWhitespaceReader{}
	got, err := ReadSDP(bufio.NewReader(reader))
	if got != "" || !errors.Is(err, io.EOF) {
		t.Fatalf("ReadSDP whitespace EOF = %q, %v; want empty, EOF", got, err)
	}
	if reader.reads != 1 {
		t.Fatalf("reader was called %d times, want once", reader.reads)
	}
}

func TestReadSDPPropagatesReaderError(t *testing.T) {
	want := errors.New("input failed")
	_, err := ReadSDP(bufio.NewReader(failingReader{err: want}))
	if !errors.Is(err, want) {
		t.Fatalf("ReadSDP error = %v; want wrapped %v", err, want)
	}
}

func TestReadSDPRejectsOversizedLine(t *testing.T) {
	reader := bufio.NewReader(strings.NewReader(strings.Repeat("a", MaxEncodedSDPSize+1) + "\nvalid"))
	_, err := ReadSDP(reader)
	if err == nil || !strings.Contains(err.Error(), "SDP input line exceeds") {
		t.Fatalf("ReadSDP oversized line error = %v, want line size limit", err)
	}
	// The caller must stop after this error instead of treating the remainder as
	// another prompt response.
}

func TestReadSDPAcceptsExactLineLimit(t *testing.T) {
	line := strings.Repeat("a", MaxEncodedSDPSize)
	got, err := ReadSDP(bufio.NewReader(strings.NewReader(line)))
	if err != nil {
		t.Fatalf("ReadSDP exact line limit: %v", err)
	}
	if len(got) != MaxEncodedSDPSize {
		t.Fatalf("ReadSDP returned %d bytes, want %d", len(got), MaxEncodedSDPSize)
	}
}

func TestSDPPromptRetriesMalformedLine(t *testing.T) {
	want := webrtc.SessionDescription{Type: webrtc.SDPTypeAnswer, SDP: "v=0\r\n"}
	encoded, err := Encode(want)
	if err != nil {
		t.Fatal(err)
	}
	reader := bufio.NewReader(strings.NewReader("not-sdp\n" + encoded + "\n"))
	got, err := SDPPrompt(reader)
	if err != nil {
		t.Fatalf("SDPPrompt: %v", err)
	}
	if got != want {
		t.Fatalf("SDPPrompt got %#v, want %#v", got, want)
	}
}
