package transport

import (
	"net"
	"testing"
	"time"
)

func TestListenerAcceptsConnection(t *testing.T) {
	accepted := make(chan struct{}, 1)

	l, err := NewListener("127.0.0.1:0", func(conn net.Conn) {
		accepted <- struct{}{}
	})
	if err != nil {
		t.Fatalf("NewListener: %v", err)
	}

	serveErr := make(chan error, 1)

	go func() {
		serveErr <- l.Serve()
	}()

	// Connect a client to the listener.
	conn, err := net.Dial("tcp", l.Addr().String())
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer conn.Close()

	// Verify that the handler receives the connection.
	select {
	case <-accepted:
	case <-time.After(2 * time.Second):
		t.Fatal("handler did not receive connection")
	}

	// Shut down the listener.
	if err := l.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Verify that Serve exits.
	select {
	case err := <-serveErr:
		if err != nil {
			t.Fatalf("Serve: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Serve did not stop")
	}
}
func TestListenerAcceptsMultipleConnections(t *testing.T) {
	const clientCount = 5

	accepted := make(chan struct{}, clientCount)

	l, err := NewListener("127.0.0.1:0", func(conn net.Conn) {
		accepted <- struct{}{}
	})
	if err != nil {
		t.Fatalf("NewListener: %v", err)
	}

	serveErr := make(chan error, 1)
	go func() {
		serveErr <- l.Serve()
	}()

	var clients []net.Conn

	for i := 0; i < clientCount; i++ {
		conn, err := net.Dial("tcp", l.Addr().String())
		if err != nil {
			t.Fatalf("Dial client %d: %v", i, err)
		}
		clients = append(clients, conn)
	}

	for _, conn := range clients {
		defer conn.Close()
	}

	for i := 0; i < clientCount; i++ {
		select {
		case <-accepted:
		case <-time.After(2 * time.Second):
			t.Fatalf("handler accepted only %d of %d connections", i, clientCount)
		}
	}

	if err := l.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	select {
	case err := <-serveErr:
		if err != nil {
			t.Fatalf("Serve: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Serve did not stop")
	}
}
func TestListenerCloseTerminatesActiveHandlers(t *testing.T) {
	handlerStarted := make(chan struct{})
	handlerExited := make(chan struct{})

	l, err := NewListener("127.0.0.1:0", func(conn net.Conn) {
		close(handlerStarted)

		var buf [1]byte
		_, _ = conn.Read(buf[:])

		close(handlerExited)
	})
	if err != nil {
		t.Fatalf("NewListener: %v", err)
	}

	serveErr := make(chan error, 1)
	go func() {
		serveErr <- l.Serve()
	}()

	client, err := net.Dial("tcp", l.Addr().String())
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer client.Close()

	select {
	case <-handlerStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("handler did not start")
	}

	if err := l.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	select {
	case <-handlerExited:
	case <-time.After(2 * time.Second):
		t.Fatal("handler did not exit after connection was closed")
	}

	select {
	case err := <-serveErr:
		if err != nil {
			t.Fatalf("Serve: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Serve did not stop")
	}
}