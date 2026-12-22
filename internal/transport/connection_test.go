package transport

import (
	"net"
	"testing"
	"time"
  "fmt"
	"replicated-kv/internal/protocol"
)

func TestConnectionRoundTrip(t *testing.T) {
	serverConn, clientConn := net.Pipe()

	defer serverConn.Close()
	defer clientConn.Close()

	server, err := NewConnection(serverConn, 2*time.Second)
	if err != nil {
		t.Fatalf("NewConnection: %v", err)
	}

	request := protocol.Request{
		ID:    1,
		Op:    protocol.OpSet,
		Key:   "name",
		Value: "Badreddine",
	}

	response := protocol.Response{
		ID:     1,
		Status: protocol.StatusOK,
		Value:  "stored",
	}

	errCh := make(chan error, 1)

	go func() {
		var received protocol.Request

		if err := server.ReadRequest(&received); err != nil {
			errCh <- err
			return
		}

		if received != request {
			errCh <- fmt.Errorf("unexpected request: got %+v, want %+v", received, request)
			return
		}

		errCh <- server.WriteResponse(&response)
	}()

	// Client sends request.
	if err := protocol.WriteFrame(clientConn, request); err != nil {
		t.Fatalf("client WriteFrame: %v", err)
	}

	// Client receives response.
	var receivedResponse protocol.Response
	if err := protocol.ReadFrame(clientConn, &receivedResponse); err != nil {
		t.Fatalf("client ReadFrame: %v", err)
	}

	if receivedResponse != response {
		t.Fatalf("unexpected response: got %+v, want %+v", receivedResponse, response)
	}

	if err := <-errCh; err != nil {
		t.Fatalf("server communication: %v", err)
	}
}

func TestConnectionReadTimeout(t *testing.T) {
	serverConn, clientConn := net.Pipe()

	defer serverConn.Close()
	defer clientConn.Close()

	server, err := NewConnection(serverConn, 100*time.Millisecond)
	if err != nil {
		t.Fatalf("NewConnection: %v", err)
	}

	var req protocol.Request

	start := time.Now()
	err = server.ReadRequest(&req)
	elapsed := time.Since(start)

	if err == nil {
		t.Fatal("expected read timeout, got nil")
	}

	if elapsed > time.Second {
		t.Fatalf("read took too long: %v", elapsed)
	}

	t.Logf("Read returned after %v with error: %v", elapsed, err)
}

func TestConnectionReadAfterClose(t *testing.T) {
	serverConn, clientConn := net.Pipe()

	defer clientConn.Close()

	server, err := NewConnection(serverConn, time.Second)
	if err != nil {
		t.Fatalf("NewConnection: %v", err)
	}

	if err := server.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	var req protocol.Request

	err = server.ReadRequest(&req)
	if err == nil {
		t.Fatal("expected error when reading from closed connection")
	}

	t.Logf("Read after close returned expected error: %v", err)
}