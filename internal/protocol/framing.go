package protocol

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
)

const MaxFrameSize = 1 << 20

var (
	ErrFrameTooLarge = errors.New("frame too large")
	ErrInvalidFrame  = errors.New("invalid frame")
	ErrBadPayload    = errors.New("bad payload")
)

func WriteFrame(w io.Writer, v any) error {
	//marshall v into json bytes
	payload, err := json.Marshal(v)
	if err != nil {
		return fmt.Errorf("encoding payload: %w", err)
	}
	//check payload size
	if len(payload) == 0 {
		return ErrInvalidFrame
	}
	if len(payload) > MaxFrameSize {
		return ErrFrameTooLarge
	}
	//create header
	var header [4]byte
	binary.BigEndian.PutUint32(header[:], uint32(len(payload)))
	//encode the payload length
	//write the header and payload completely
	if err := writeFull(w, header[:]); err != nil {
		return fmt.Errorf("writing header: %w", err)
	}

	if err := writeFull(w, payload); err != nil {
		return fmt.Errorf("writing payload: %w", err)
	}

	return nil

}
func ReadFrame(r io.Reader, v any) error {
	//read the header
	var header [4]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return fmt.Errorf("read header: %w", err)
	}
	n := binary.BigEndian.Uint32(header[:])
	if n == 0 {
		return ErrInvalidFrame
	}
	if n > MaxFrameSize {
		return ErrFrameTooLarge
	}

	//decode payload
	payload := make([]byte, n)
	if _, err := io.ReadFull(r, payload); err != nil {
		if errors.Is(err, io.EOF) {
			err = io.ErrUnexpectedEOF
		}
		return fmt.Errorf("read payload: %w", err)
	}
	if err := json.Unmarshal(payload, v); err != nil {
		return fmt.Errorf("%w,%w", ErrBadPayload, err)
	}
	return nil
}

// we need this helper to garantee that the entire buffer is written
func writeFull(w io.Writer, data []byte) error {
	for len(data) > 0 {
		n, err := w.Write(data)
		data = data[n:]
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
	}
	return nil
}
