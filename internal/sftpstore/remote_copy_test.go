package sftpstore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"testing"
)

type concurrentReader struct {
	data   []byte
	called bool
}

func (r *concurrentReader) Read([]byte) (int, error) {
	return 0, errors.New("sequential read used")
}

func (r *concurrentReader) WriteTo(w io.Writer) (int64, error) {
	r.called = true
	n, err := w.Write(r.data)
	return int64(n), err
}

func TestCopyAndHashFromRemote(t *testing.T) {
	data := []byte("region contents")
	hash := sha256.Sum256(data)
	expected := hex.EncodeToString(hash[:])
	for _, tc := range []struct {
		name string
		data []byte
		size int64
		hash string
		ok   bool
	}{
		{"valid", data, int64(len(data)), expected, true},
		{"oversize", data, 2, expected, false},
		{"short", data, int64(len(data) + 1), expected, false},
		{"corrupt", data, int64(len(data)), "bad", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source := &concurrentReader{data: tc.data}
			var output bytes.Buffer
			err := copyAndHashFromRemote(context.Background(), &output, source, tc.size, tc.hash)
			if !source.called || (err == nil) != tc.ok {
				t.Fatalf("called=%t error=%v", source.called, err)
			}
			if tc.ok && !bytes.Equal(output.Bytes(), tc.data) {
				t.Fatal("output differs")
			}
		})
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := copyAndHashFromRemote(ctx, io.Discard, &concurrentReader{data: data}, int64(len(data)), expected); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled copy: %v", err)
	}
}
