package server

import (
	"encoding/binary"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"replicated-kv/internal/protocol"
)

// startHandler runs Handle on one end of an in-memory pipe. It returns the
// client end and a channel that is closed when Handle returns.
func startHandler(t *testing.T, timeout time.Duration, d Dispatch) (net.Conn, <-chan struct{}) {
	t.Helper()
	h, err := NewHandler(timeout, d)
	if err != nil {
		t.Fatalf("NewHandler: %v", err)
	}
	client, serverEnd := net.Pipe()
	done := make(chan struct{})
	go func() {
		h.Handle(serverEnd)
		serverEnd.Close() // in production the listener owns this
		close(done)
	}()
	// a buggy handler fails the test in 2s instead of hanging
	client.SetDeadline(time.Now().Add(2 * time.Second))
	t.Cleanup(func() {
		client.Close()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Error("Handle did not return")
		}
	})
	return client, done
}

// countingDispatch counts calls and deliberately returns a wrong ID.
func countingDispatch() (Dispatch, *atomic.Int32) {
	var n atomic.Int32
	return func(req protocol.Request) protocol.Response {
		n.Add(1)
		return protocol.Response{ID: 999, Status: protocol.StatusOK, Value: "ok"}
	}, &n
}

func readResponse(t *testing.T, c net.Conn) protocol.Response {
	t.Helper()
	var resp protocol.Response
	if err := protocol.ReadFrame(c, &resp); err != nil {
		t.Fatalf("ReadFrame: %v", err)
	}
	return resp
}

func roundTrip(t *testing.T, c net.Conn, req protocol.Request) protocol.Response {
	t.Helper()
	if err := protocol.WriteFrame(c, req); err != nil {
		t.Fatalf("WriteFrame: %v", err)
	}
	return readResponse(t, c)
}

// rawFrame builds a frame by hand, independent of WriteFrame.
func rawFrame(payload []byte) []byte {
	b := make([]byte, 4+len(payload))
	binary.BigEndian.PutUint32(b, uint32(len(payload)))
	copy(b[4:], payload)
	return b
}

func waitClosed(t *testing.T, done <-chan struct{}, within time.Duration) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(within):
		t.Fatalf("Handle still running after %v", within)
	}
}

func validGet(id uint64) protocol.Request {
	return protocol.Request{ID: id, Op: protocol.OpGet, Key: "k"}
}

func TestHandleSetsResponseID(t *testing.T) {
	d, _ := countingDispatch()
	c, _ := startHandler(t, time.Second, d)

	resp := roundTrip(t, c, validGet(7))
	if resp.ID != 7 {
		t.Errorf("resp.ID = %d, want 7 (loop must overwrite the dispatcher's ID)", resp.ID)
	}
	if resp.Status != protocol.StatusOK {
		t.Errorf("status = %q, want OK", resp.Status)
	}
}

func TestHandleRejectsInvalidRequests(t *testing.T) {
	d, calls := countingDispatch()
	c, _ := startHandler(t, time.Second, d)

	invalid := []protocol.Request{
		{ID: 0, Op: protocol.OpGet, Key: "k"},   // zero ID
		{ID: 1, Op: protocol.OpGet, Key: ""},    // empty key
		{ID: 2, Op: "NOPE", Key: "k"},           // unknown op
		{ID: 3, Op: protocol.OpSet, Key: "k"},   // SET without value
	}
	for _, req := range invalid {
		resp := roundTrip(t, c, req)
		if resp.Status != protocol.StatusBadRequest {
			t.Errorf("req %+v: status = %q, want BAD_REQUEST", req, resp.Status)
		}
		if resp.ID != req.ID {
			t.Errorf("req %+v: resp.ID = %d", req, resp.ID)
		}
	}
	if n := calls.Load(); n != 0 {
		t.Errorf("dispatch called %d times for invalid requests, want 0", n)
	}

	// the connection must still work afterwards
	if resp := roundTrip(t, c, validGet(10)); resp.Status != protocol.StatusOK {
		t.Errorf("valid request after invalid ones: status = %q", resp.Status)
	}
	if n := calls.Load(); n != 1 {
		t.Errorf("dispatch calls = %d, want 1", n)
	}
}

func TestHandleManyRequestsOneConnection(t *testing.T) {
	d, calls := countingDispatch()
	c, done := startHandler(t, time.Second, d)

	for i := uint64(1); i <= 100; i++ {
		if resp := roundTrip(t, c, validGet(i)); resp.ID != i {
			t.Fatalf("request %d: resp.ID = %d", i, resp.ID)
		}
	}
	if n := calls.Load(); n != 100 {
		t.Errorf("dispatch calls = %d, want 100", n)
	}
	select {
	case <-done:
		t.Error("handler exited while the connection was healthy")
	default:
	}
}

func TestHandleBadJSONIsRecoverable(t *testing.T) {
	d, calls := countingDispatch()
	c, _ := startHandler(t, time.Second, d)

	if _, err := c.Write(rawFrame([]byte("{bad"))); err != nil {
		t.Fatalf("Write: %v", err)
	}
	resp := readResponse(t, c)
	if resp.Status != protocol.StatusBadRequest || resp.ID != 0 {
		t.Errorf("bad JSON reply = %+v, want BAD_REQUEST with ID 0", resp)
	}

	// stream must still be in sync
	if resp := roundTrip(t, c, validGet(5)); resp.ID != 5 || resp.Status != protocol.StatusOK {
		t.Errorf("request after bad JSON: %+v", resp)
	}
	if n := calls.Load(); n != 1 {
		t.Errorf("dispatch calls = %d, want 1", n)
	}
}

func TestHandleClosesOnFatalInput(t *testing.T) {
	cases := []struct {
		name        string
		data        []byte
		closeClient bool // true: the client hangs up; false: the handler must close by itself
	}{
		{"oversized header (2 MiB)", []byte{0x00, 0x20, 0x00, 0x00}, false},
		{"max uint32 header", []byte{0xff, 0xff, 0xff, 0xff}, false},
		{"zero-length frame", []byte{0, 0, 0, 0}, false},
		{"truncated body", []byte{0, 0, 0, 5, '{', '}'}, true},
		{"partial header", []byte{0, 0}, true},
		{"clean disconnect", nil, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			d, calls := countingDispatch()
			c, done := startHandler(t, time.Second, d)

			if len(tc.data) > 0 {
				if _, err := c.Write(tc.data); err != nil {
					t.Fatalf("Write: %v", err)
				}
			}
			if tc.closeClient {
				c.Close()
			}
			waitClosed(t, done, time.Second)

			if n, _ := c.Read(make([]byte, 1)); n != 0 {
				t.Error("server sent data before closing")
			}
			if n := calls.Load(); n != 0 {
				t.Errorf("dispatch called %d times, want 0", n)
			}
		})
	}
}

func TestHandleIdleTimeout(t *testing.T) {
	d, _ := countingDispatch()
	_, done := startHandler(t, 50*time.Millisecond, d)

	t0 := time.Now()
	waitClosed(t, done, time.Second)
	if time.Since(t0) < 40*time.Millisecond {
		t.Error("handler closed before the timeout")
	}
}

func TestHandleDeadlineIsRearmed(t *testing.T) {
	d, _ := countingDispatch()
	c, done := startHandler(t, 150*time.Millisecond, d)

	// 6 rounds x 50ms = 300ms, longer than the 150ms timeout,
	// but no single gap is
	for i := uint64(1); i <= 6; i++ {
		time.Sleep(50 * time.Millisecond)
		if resp := roundTrip(t, c, validGet(i)); resp.ID != i {
			t.Fatalf("round %d: resp.ID = %d", i, resp.ID)
		}
	}
	select {
	case <-done:
		t.Error("handler closed while the client was active")
	default:
	}
}

func TestHandleWriteTimeout(t *testing.T) {
	d, _ := countingDispatch()
	c, done := startHandler(t, 50*time.Millisecond, d)

	// send a request and never read the reply
	if err := protocol.WriteFrame(c, validGet(1)); err != nil {
		t.Fatalf("WriteFrame: %v", err)
	}
	waitClosed(t, done, time.Second)
}