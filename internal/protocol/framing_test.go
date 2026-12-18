package protocol

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"testing"
)

func TestFrameRoundTrip(t *testing.T) {
	sent := Request{
		ID:    42,
		Op:    OpSet,
		Key:   "name",
		Value: "Alice",
	}
	var buf bytes.Buffer
	if err := WriteFrame(&buf, sent); err != nil {
		t.Fatalf("WriteFrame: %v", err)
	}
	var got Request
	if err := ReadFrame(&buf, &got); err != nil {
		t.Fatalf("ReadFrame: %v", err)
	}
	if got != sent {
		t.Errorf("got %+v, want %+v", got, sent)
	}
}

func TestResponseFrameRoundTrip(t *testing.T) {
	want := Response{
		ID:     42,
		Status: StatusOK,
		Value:  "Alice",
		Leader: "node-1",
	}

	var buf bytes.Buffer

	// Encode the response into a frame.
	if err := WriteFrame(&buf, want); err != nil {
		t.Fatalf("WriteFrame: %v", err)
	}

	// Decode the frame into another response.
	var got Response
	if err := ReadFrame(&buf, &got); err != nil {
		t.Fatalf("ReadFrame: %v", err)
	}

	// Compare the original and decoded responses.
	if got != want {
		t.Errorf("got %+v, want %+v", got, want)
	}
}
func TestMultipleFrames(t *testing.T) {
	first := Request{
		ID:    1,
		Op:    OpSet,
		Key:   "name",
		Value: "Alice",
	}
	second := Request{
		ID:  2,
		Op:  OpGet,
		Key: "name",
	}
	var buf bytes.Buffer
	// Write two frames into the same buffer.
	if err := WriteFrame(&buf, first); err != nil {
		t.Fatalf("WriteFrame first: %v", err)
	}

	if err := WriteFrame(&buf, second); err != nil {
		t.Fatalf("WriteFrame second: %v", err)
	}
	// Read the first frame.
	var gotFirst Request
	if err := ReadFrame(&buf, &gotFirst); err != nil {
		t.Fatalf("ReadFrame first: %v", err)
	}

	// Read the second frame.
	var gotSecond Request
	if err := ReadFrame(&buf, &gotSecond); err != nil {
		t.Fatalf("ReadFrame second: %v", err)
	}

	if gotFirst != first {
		t.Errorf("first: got %+v, want %+v", gotFirst, first)
	}

	if gotSecond != second {
		t.Errorf("second: got %+v, want %+v", gotSecond, second)
	}
}
func TestReadFrameTruncatedPayload(t *testing.T) {
	var header [4]byte

	// Declare a payload of 5 bytes.
	binary.BigEndian.PutUint32(header[:], 5)

	// Send the header, but no payload.
	reader := bytes.NewReader(header[:])

	var got Request
	err := ReadFrame(reader, &got)

	if !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("expected io.ErrUnexpectedEOF, got %v", err)
	}
}
