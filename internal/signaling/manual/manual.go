// Package manual implements copy-and-paste signaling: each peer prints its
// session description as one encoded line and reads the other peer's line from
// interactive input.
package manual

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/afsan7/beam/internal/lineinput"
	"github.com/pion/webrtc/v4"
)

// SDP size limits keep pasted signaling data from consuming unbounded memory.
// They apply to the base64 text and the JSON after decompression, respectively.
const (
	MaxEncodedSDPSize = lineinput.MaxLineLen
	MaxDecodedSDPSize = 4 << 20
)

// Encode serializes obj as JSON, compresses it with gzip, and base64 encodes it.
// The format is kept compatible with existing Beam signaling data.
func Encode(obj any) (string, error) {
	serialized, err := json.Marshal(obj)
	if err != nil {
		return "", fmt.Errorf("marshal SDP JSON: %w", err)
	}
	if len(serialized) > MaxDecodedSDPSize {
		return "", fmt.Errorf("SDP JSON exceeds %d-byte limit", MaxDecodedSDPSize)
	}

	var compressed bytes.Buffer
	writer, err := gzip.NewWriterLevel(&compressed, gzip.BestCompression)
	if err != nil {
		return "", fmt.Errorf("create gzip writer: %w", err)
	}
	if _, err := writer.Write(serialized); err != nil {
		_ = writer.Close()
		return "", fmt.Errorf("compress SDP JSON: %w", err)
	}
	if err := writer.Close(); err != nil {
		return "", fmt.Errorf("finish compressed SDP JSON: %w", err)
	}

	encoded := base64.StdEncoding.EncodeToString(compressed.Bytes())
	if len(encoded) > MaxEncodedSDPSize {
		return "", fmt.Errorf("encoded SDP exceeds %d-byte limit", MaxEncodedSDPSize)
	}
	return encoded, nil
}

// Decode decodes the base64(gzip(JSON)) SDP representation into obj.
func Decode(encoded string, obj any) error {
	if len(encoded) > MaxEncodedSDPSize {
		return fmt.Errorf("encoded SDP exceeds %d-byte limit", MaxEncodedSDPSize)
	}

	compressed, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		return fmt.Errorf("decode SDP base64: %w", err)
	}

	reader, err := gzip.NewReader(bytes.NewReader(compressed))
	if err != nil {
		return fmt.Errorf("open compressed SDP: %w", err)
	}
	data, readErr := io.ReadAll(io.LimitReader(reader, MaxDecodedSDPSize+1))
	closeErr := reader.Close()
	if readErr != nil {
		return fmt.Errorf("decompress SDP JSON: %w", readErr)
	}
	if closeErr != nil {
		return fmt.Errorf("close compressed SDP: %w", closeErr)
	}
	if len(data) > MaxDecodedSDPSize {
		return fmt.Errorf("decompressed SDP exceeds %d-byte limit", MaxDecodedSDPSize)
	}
	if err := json.Unmarshal(data, obj); err != nil {
		return fmt.Errorf("decode SDP JSON: %w", err)
	}
	return nil
}

// Signaler exchanges session descriptions through a terminal or pipes.
type Signaler struct {
	// Input supplies the remote peer's pasted line.
	Input *lineinput.Reader
	// Out receives the encoded local description as a single line. It is
	// normally stdout so the line can be piped or copied cleanly.
	Out io.Writer
	// Prompt receives instructions for the user. It is normally stderr.
	Prompt io.Writer
	// Peer names the other side in prompts, such as "receiver".
	Peer string
	// Emit, if set, replaces writing the encoded line to Out (for example to
	// wrap it in a JSON event).
	Emit func(encoded string) error
	// Pending, if set, is a line the user already pasted elsewhere (say, at
	// a prompt for a code); the first Receive uses it before reading Input.
	Pending string
}

// Send prints the local description for the user to pass to the peer.
func (s *Signaler) Send(_ context.Context, desc webrtc.SessionDescription) error {
	encoded, err := Encode(desc)
	if err != nil {
		return err
	}
	fmt.Fprintf(s.Prompt, "Copy this %s and give it to the %s:\n", noun(desc.Type), s.Peer)
	if s.Emit != nil {
		return s.Emit(encoded)
	}
	if _, err := fmt.Fprintln(s.Out, encoded); err != nil {
		return fmt.Errorf("write %s: %w", noun(desc.Type), err)
	}
	return nil
}

// Receive reads the peer's description, reprompting on lines that do not
// decode or that carry the wrong description type.
func (s *Signaler) Receive(ctx context.Context) (webrtc.SessionDescription, error) {
	want := webrtc.SDPTypeAnswer
	if s.Peer == "sender" {
		want = webrtc.SDPTypeOffer
	}
	if s.Pending == "" {
		fmt.Fprintf(s.Prompt, "Paste the %s's %s, then press Enter:\n", s.Peer, noun(want))
	}
	for {
		line, err := s.Pending, error(nil)
		s.Pending = ""
		if line == "" {
			line, err = s.Input.ReadLine(ctx)
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				return webrtc.SessionDescription{}, fmt.Errorf("input closed before the %s's %s was pasted", s.Peer, noun(want))
			}
			return webrtc.SessionDescription{}, err
		}
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		var desc webrtc.SessionDescription
		if err := Decode(line, &desc); err != nil {
			fmt.Fprintf(s.Prompt, "That is not a valid Beam %s (%v). Paste it again:\n", noun(want), err)
			continue
		}
		if desc.Type != want {
			fmt.Fprintf(s.Prompt, "That is a %s, but the %s's %s is needed. Paste it again:\n", noun(desc.Type), s.Peer, noun(want))
			continue
		}
		return desc, nil
	}
}

func noun(t webrtc.SDPType) string {
	if t == webrtc.SDPTypeOffer {
		return "offer"
	}
	return "reply"
}
