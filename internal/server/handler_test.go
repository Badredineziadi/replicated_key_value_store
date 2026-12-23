
package server

import (
	"net"
	"testing"
	"time"

	"replicated-kv/internal/protocol"
)

func setupHandler(t *testing.T) (*Handler, net.Conn, net.Conn) {
	t.Helper()

	handler, err := NewHandler(2 * time.Second)
	if err != nil {
		t.Fatalf("NewHandler: %v", err)
	}

	serverConn, clientConn := net.Pipe()

	go handler.Handle(serverConn)

	t.Cleanup(func() {
		clientConn.Close()
		serverConn.Close()
	})

	return handler, serverConn, clientConn
}

func sendRequest(t *testing.T, conn net.Conn, req protocol.Request) protocol.Response {
	t.Helper()

	if err := protocol.WriteFrame(conn, req); err != nil {
		t.Fatalf("WriteFrame: %v", err)
	}

	var resp protocol.Response
	if err := protocol.ReadFrame(conn, &resp); err != nil {
		t.Fatalf("ReadFrame: %v", err)
	}

	return resp
}

// Test 1: A valid SET request returns OK.
func TestHandlerSetRequest(t *testing.T) {
	_, _, clientConn := setupHandler(t)

	req := protocol.Request{
		ID:    1,
		Op:    protocol.OpSet,
		Key:   "name",
		Value: "Badreddine",
	}

	resp := sendRequest(t, clientConn, req)

	if resp.ID != req.ID {
		t.Fatalf("response ID = %d, want %d", resp.ID, req.ID)
	}

	if resp.Status != protocol.StatusOK {
		t.Fatalf("response status = %q, want %q", resp.Status, protocol.StatusOK)
	}

	if resp.Value != "stored" {
		t.Fatalf("response value = %q, want %q", resp.Value, "stored")
	}
}

// Test 2: An unsupported operation returns BAD_REQUEST.
func TestHandlerUnknownOperation(t *testing.T) {
	_, _, clientConn := setupHandler(t)

	req := protocol.Request{
		ID: 1,
		Op: "UNKNOWN",
		Key: "name",
	}

	resp := sendRequest(t, clientConn, req)

	if resp.Status != protocol.StatusBadRequest {
		t.Fatalf("response status = %q, want %q",
			resp.Status, protocol.StatusBadRequest)
	}
}

// Test 3: An invalid request does not terminate the connection.
func TestHandlerInvalidRequestKeepsConnectionAlive(t *testing.T) {
	_, _, clientConn := setupHandler(t)

	invalidReq := protocol.Request{
		ID: 1,
		Op: protocol.OpGet,
		Key: "",
	}

	resp := sendRequest(t, clientConn, invalidReq)

	if resp.Status != protocol.StatusBadRequest {
		t.Fatalf("invalid request status = %q, want %q",
			resp.Status, protocol.StatusBadRequest)
	}

	validReq := protocol.Request{
		ID: 2,
		Op: protocol.OpGet,
		Key: "name",
	}

	resp = sendRequest(t, clientConn, validReq)

	if resp.Status != protocol.StatusOK {
		t.Fatalf("valid request status = %q, want %q",
			resp.Status, protocol.StatusOK)
	}
}

// Test 4: Multiple requests work on the same TCP connection.
func TestHandlerMultipleRequests(t *testing.T) {
	_, _, clientConn := setupHandler(t)

	requests := []protocol.Request{
		{ID: 1, Op: protocol.OpSet, Key: "name", Value: "Badreddine"},
		{ID: 2, Op: protocol.OpGet, Key: "name"},
		{ID: 3, Op: protocol.OpDelete, Key: "name"},
	}

	for _, req := range requests {
		resp := sendRequest(t, clientConn, req)

		if resp.ID != req.ID {
			t.Fatalf("response ID = %d, want %d", resp.ID, req.ID)
		}

		if resp.Status != protocol.StatusOK {
			t.Fatalf("request %d: status = %q, want %q",
				req.ID, resp.Status, protocol.StatusOK)
		}
	}
}

// Test 5: Every response preserves its request ID.
func TestHandlerPreservesRequestIDs(t *testing.T) {
	_, _, clientConn := setupHandler(t)

	ids := []uint64{10, 25, 100, 999}

	for _, id := range ids {
		req := protocol.Request{
			ID:  id,
			Op:  protocol.OpGet,
			Key: "name",
		}

		resp := sendRequest(t, clientConn, req)

		if resp.ID != id {
			t.Errorf("response ID = %d, want %d", resp.ID, id)
		}
	}
}
