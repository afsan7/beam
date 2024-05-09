package lib

import (
	"bytes"
	"compress/gzip"
	"encoding/base64"
	"encoding/json"
	"io"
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

//Decoder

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
