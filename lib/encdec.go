package lib

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/pion/webrtc/v3"
)

// Compresses, encodes the SDP object into base64 and returns the string
func Encode(obj interface{}) (string, error) {

	serialize, err := json.Marshal(obj)
	if err != nil {
		return "", err
	}

	// Variable to store gzip compressed data
	var compData bytes.Buffer
	//gzip writer with best compression
	gz, err := gzip.NewWriterLevel(&compData, gzip.BestCompression)

	if err != nil {
		panic(err)
	}

	if _, err := gz.Write(serialize); err != nil {
		panic(err)
	}

	if err := gz.Close(); err != nil {
		panic(err)
	}

	sdp := base64.StdEncoding.EncodeToString(compData.Bytes())
	return sdp, nil
}

// Decoder : Decodes base64 string into SDP Object
func Decode(enc string, obj interface{}) error {
	dec, err := base64.StdEncoding.DecodeString(enc)

	if err != nil {
		return err
	}

	br := bytes.NewReader(dec)
	gz, err := gzip.NewReader(br)

	if err != nil {
		panic(err)
	}
	data, err := io.ReadAll(gz)
	if err != nil {
		panic(err)
	}
	if err := gz.Close(); err != nil {
		panic(err)
	}

	return json.Unmarshal(data, obj)

}

func ReadSDP() (string, error) {
	reader := bufio.NewReader(os.Stdin)
	var in string

	for {
		var err error
		in, err = reader.ReadString("\n")
		if err != io.EOF && err != nil {
			return "", err
		}
		in = strings.TrimSpace(in)
		if len(in) > 0 {
			break
		}
	}

	fmt.Println("")
	return in, nil

}

func SDPPrompt() (webrtc.SessionDescription, error) {
	fmt.Println("Paste the remote SDP:")

	//store remote SDP in answer variable
	answer := webrtc.SessionDescription{}
	for {
		sdp, err := ReadSDP()
		if err != nil {
			return answer, err
		}
		if err := Decode(sdp, &answer); err == nil {
			break
		}
		fmt.Println("Invalid SDP, Enter again")
	}

	return answer, nil
}
