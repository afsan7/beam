package lib

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/pion/webrtc/v3"
)

// SDP size limits keep pasted signaling data from consuming unbounded memory.
// They apply to the base64 text and the JSON after decompression, respectively.
const (
	MaxEncodedSDPSize = 1 << 20
	MaxDecodedSDPSize = 4 << 20
)

// Encode serializes obj as JSON, compresses it with gzip, and base64 encodes it.
// The format is kept compatible with existing Beam signaling data.
func Encode(obj interface{}) (string, error) {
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
func Decode(encoded string, obj interface{}) error {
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

// ReadSDP reads the next non-empty SDP line from reader. The caller should reuse
// the same buffered reader for subsequent prompts so prefetched input is retained.
// A final non-empty line without a newline is accepted; empty EOF returns io.EOF.
func ReadSDP(reader *bufio.Reader) (string, error) {
	if reader == nil {
		return "", errors.New("SDP input reader is nil")
	}

	for {
		line := make([]byte, 0, 256)
		observedEOF := false
		for {
			b, err := reader.ReadByte()
			if err != nil {
				if !errors.Is(err, io.EOF) {
					return "", fmt.Errorf("read SDP input: %w", err)
				}
				if len(line) == 0 {
					return "", io.EOF
				}
				observedEOF = true
				break
			}
			if b == '\n' {
				break
			}
			line = append(line, b)
			if len(line) > MaxEncodedSDPSize {
				return "", fmt.Errorf("SDP input line exceeds %d-byte limit", MaxEncodedSDPSize)
			}
		}

		input := strings.TrimSpace(string(line))
		if input != "" {
			fmt.Println("")
			return input, nil
		}
		if observedEOF {
			return "", io.EOF
		}
	}
}

// SDPPrompt reads and decodes SDP from reader, retrying ordinary malformed SDP
// lines. Input errors, including EOF, are returned to the session caller.
func SDPPrompt(reader *bufio.Reader) (webrtc.SessionDescription, error) {
	fmt.Println("Paste the remote SDP:")

	answer := webrtc.SessionDescription{}
	for {
		encoded, err := ReadSDP(reader)
		if err != nil {
			return answer, err
		}
		if err := Decode(encoded, &answer); err == nil {
			return answer, nil
		}
		fmt.Println("Invalid SDP, Enter again")
	}
}
