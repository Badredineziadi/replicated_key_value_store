0package client

import (
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"replicated-kv/internal/protocol"
	"replicated-kv/internal/server"
	"replicated-kv/internal/transport"
)

// ---------- helpers ----------

// startTestServer runs a real TCP listener on 127.0.0.1:0 and calls handler
// for every accepted connection. It returns the address and an accept counter.
// Cleanup closes the listener, then every accepted connection, then waits for
// all handlers to return.
func startTestServer(t *testing.T, handler func(net.Conn)) (string, *atomic.Int32) {
	t.Helper()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}

	var (
		accepts    atomic.Int32
		mu         sync.Mutex
		conns      []net.Conn
		wg         sync.WaitGroup
		acceptDone = make(chan struct{})
	)

	go func() {
		defer close(acceptDone)
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			accepts.Add(1)
			mu.Lock()
			conns = append(conns, conn)
			mu.Unlock()
			wg.Add(1)
			go func() {
				defer wg.Done()
				handler(conn)
			}()
		}
	}()

	t.Cleanup(func() {
		ln.Close()
		<-acceptDone // no more connections can appear after this
		mu.Lock()
		for _, c := range conns {
			c.Close()
		}
		mu.Unlock()
		wg.Wait()
	})

	return ln.Addr().String(), &accepts
}

func dial(t *testing.T, addr string, timeout time.Duration) *Client {
	t.Helper()
	c, err := Dial(addr, timeout)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

func getReq(key string) protocol.Request {
	return protocol.Request{Op: protocol.OpGet, Key: key}
}

// waitForPeerClose blocks until the peer closes the connection. It clears the
// read deadline that transport.Connection left on the conn.
func waitForPeerClose(conn net.Conn) {
	conn.SetReadDeadline(time.Time{})
	io.Copy(io.Discard, conn)
}

func waitClosed(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(time.Second):
		t.Fatal("server never saw the client close the connection")
	}
}

// ---------- fake servers ----------

// echoHandler replies to every request with the same ID and Value = Key.
func echoHandler(conn net.Conn) {
	defer conn.Close()
	tc, err := transport.NewConnection(conn, 2*time.Second)
	if err != nil {
		return
	}
	for {
		var req protocol.Request
		if err := tc.ReadRequest(&req); err != nil {
			return
		}
		resp := protocol.Response{ID: req.ID, Status: protocol.StatusOK, Value: req.Key}
		if err := tc.WriteResponse(&resp); err != nil {
			return
		}
	}
}

// wrongIDHandler answers the first request with the wrong ID, then waits for
// the client to hang up and signals sawEOF.
func wrongIDHandler(sawEOF chan<- struct{}) func(net.Conn) {
	return func(conn net.Conn) {
		defer conn.Close()
		tc, err := transport.NewConnection(conn, 2*time.Second)
		if err != nil {
			return
		}
		var req protocol.Request
		if err := tc.ReadRequest(&req); err != nil {
			return
		}
		resp := protocol.Response{ID: req.ID + 5, Status: protocol.StatusOK}
		if err := tc.WriteResponse(&resp); err != nil {
			return
		}
		waitForPeerClose(conn)
		close(sawEOF)
	}
}

// rejectOnceHandler answers the first request with BAD_REQUEST and ID 0, then
// behaves like echoHandler.
func rejectOnceHandler(conn net.Conn) {
	defer conn.Close()
	tc, err := transport.NewConnection(conn, 2*time.Second)
	if err != nil {
		return
	}
	first := true
	for {
		var req protocol.Request
		if err := tc.ReadRequest(&req); err != nil {
			return
		}
		var resp protocol.Response
		if first {
			first = false
			resp = protocol.Response{ID: 0, Status: protocol.StatusBadRequest, Value: "malformed"}
		} else {
			resp = protocol.Response{ID: req.ID, Status: protocol.StatusOK, Value: req.Key}
		}
		if err := tc.WriteResponse(&resp); err != nil {
			return
		}
	}
}

// silentHandler reads one request, never replies, and signals sawEOF when the
// client hangs up.
func silentHandler(sawEOF chan<- struct{}) func(net.Conn) {
	return func(conn net.Conn) {
		defer conn.Close()
		tc, err := transport.NewConnection(conn, 2*time.Second)
		if err != nil {
			return
		}
		var req protocol.Request
		if err := tc.ReadRequest(&req); err != nil {
			return
		}
		waitForPeerClose(conn)
		close(sawEOF)
	}
}

// ---------- tests ----------

func TestDoRoundTrip(t *testing.T) {
	addr, _ := startTestServer(t, echoHandler)
	c := dial(t, addr, time.Second)

	// the caller's ID must be ignored
	resp, err := c.Do(protocol.Request{ID: 99, Op: protocol.OpGet, Key: "k"})
	if err != nil {
		t.Fatalf("Do: %v", err)
	}
	if resp.ID != 1 {
		t.Errorf("resp.ID = %d, want 1 (first request gets ID 1)", resp.ID)
	}
	if resp.Status != protocol.StatusOK || resp.Value != "k" {
		t.Errorf("resp = %+v", resp)
	}
}

func TestManyRequestsOneConnection(t *testing.T) {
	addr, accepts := startTestServer(t, echoHandler)
	c := dial(t, addr, time.Second)

	for i := 1; i <= 1000; i++ {
		resp, err := c.Do(getReq("k"))
		if err != nil {
			t.Fatalf("request %d: %v", i, err)
		}
		if resp.ID != uint64(i) {
			t.Fatalf("request %d: resp.ID = %d", i, resp.ID)
		}
	}
	if n := accepts.Load(); n != 1 {
		t.Errorf("server accepted %d connections, want 1", n)
	}
}

func TestConcurrentDo(t *testing.T) {
	addr, _ := startTestServer(t, echoHandler)
	c := dial(t, addr, 5*time.Second)

	var wg sync.WaitGroup
	for g := 0; g < 20; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				key := fmt.Sprintf("g%d-%d", g, i)
				resp, err := c.Do(getReq(key))
				if err != nil {
					t.Errorf("goroutine %d call %d: %v", g, i, err)
					return
				}
				// a response meant for another caller would carry another key
				if resp.Value != key {
					t.Errorf("goroutine %d call %d: got %q, want %q", g, i, resp.Value, key)
					return
				}
			}
		}(g)
	}
	wg.Wait()
}

func TestWrongIDBreaksClient(t *testing.T) {
	sawEOF := make(chan struct{})
	addr, _ := startTestServer(t, wrongIDHandler(sawEOF))
	c := dial(t, addr, time.Second)

	_, err := c.Do(getReq("k"))
	if !errors.Is(err, ErrClosed) {
		t.Fatalf("first Do error = %v, want ErrClosed", err)
	}

	start := time.Now()
	_, err = c.Do(getReq("k"))
	if !errors.Is(err, ErrClosed) {
		t.Errorf("second Do error = %v, want ErrClosed", err)
	}
	if time.Since(start) > 100*time.Millisecond {
		t.Error("second Do should fail without touching the socket")
	}

	// the client must have closed the socket, not just flagged itself
	waitClosed(t, sawEOF)
}

func TestRejectedKeepsClientUsable(t *testing.T) {
	addr, _ := startTestServer(t, rejectOnceHandler)
	c := dial(t, addr, time.Second)

	_, err := c.Do(getReq("a"))
	if !errors.Is(err, ErrRejected) {
		t.Fatalf("first Do error = %v, want ErrRejected", err)
	}
	if errors.Is(err, ErrClosed) {
		t.Error("a rejected request must not break the client")
	}
	if !strings.Contains(err.Error(), "malformed") {
		t.Errorf("error %q should carry the server's message", err)
	}

	resp, err := c.Do(getReq("b"))
	if err != nil {
		t.Fatalf("second Do: %v", err)
	}
	// the failed call still consumed ID 1
	if resp.ID != 2 || resp.Value != "b" {
		t.Errorf("resp = %+v, want ID 2 and Value b", resp)
	}
}

func TestNoReplyTimesOut(t *testing.T) {
	sawEOF := make(chan struct{})
	addr, _ := startTestServer(t, silentHandler(sawEOF))
	c := dial(t, addr, 200*time.Millisecond)

	start := time.Now()
	_, err := c.Do(getReq("k"))
	elapsed := time.Since(start)

	if err == nil {
		t.Fatal("expected an error")
	}
	if !errors.Is(err, ErrClosed) {
		t.Errorf("error %v should wrap ErrClosed", err)
	}
	if !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Errorf("error %v should wrap os.ErrDeadlineExceeded", err)
	}
	if elapsed < 150*time.Millisecond || elapsed > time.Second {
		t.Errorf("Do took %v, want about 200ms", elapsed)
	}

	start = time.Now()
	if _, err := c.Do(getReq("k")); !errors.Is(err, ErrClosed) {
		t.Errorf("second Do error = %v, want ErrClosed", err)
	}
	if time.Since(start) > 100*time.Millisecond {
		t.Error("second Do should fail immediately")
	}

	waitClosed(t, sawEOF)
}

func TestServerHangsUp(t *testing.T) {
	addr, _ := startTestServer(t, func(conn net.Conn) { conn.Close() })
	c := dial(t, addr, time.Second)

	_, err := c.Do(getReq("k"))
	// the underlying cause varies (EOF or connection reset); don't assert it
	if !errors.Is(err, ErrClosed) {
		t.Errorf("error = %v, want ErrClosed", err)
	}
}

func TestCloseSemantics(t *testing.T) {
	t.Run("idempotent", func(t *testing.T) {
		addr, _ := startTestServer(t, echoHandler)
		c, err := Dial(addr, time.Second)
		if err != nil {
			t.Fatalf("Dial: %v", err)
		}
		if err := c.Close(); err != nil {
			t.Errorf("first Close: %v", err)
		}
		if err := c.Close(); err != nil {
			t.Errorf("second Close: %v", err)
		}
		if _, err := c.Do(getReq("k")); !errors.Is(err, ErrClosed) {
			t.Errorf("Do after Close = %v, want ErrClosed", err)
		}
	})

	t.Run("on a broken client", func(t *testing.T) {
		sawEOF := make(chan struct{})
		addr, _ := startTestServer(t, wrongIDHandler(sawEOF))
		c := dial(t, addr, time.Second)
		if _, err := c.Do(getReq("k")); err == nil {
			t.Fatal("expected the client to break")
		}
		if err := c.Close(); err != nil {
			t.Errorf("Close on broken client: %v", err)
		}
	})
}

func TestDialErrors(t *testing.T) {
	if _, err := Dial("127.0.0.1:1", 0); err == nil {
		t.Error("non-positive timeout should be rejected")
	}

	// an address that was listening a moment ago and is now closed
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := ln.Addr().String()
	ln.Close()

	start := time.Now()
	if _, err := Dial(addr, time.Second); err == nil {
		t.Error("dialing a closed port should fail")
	}
	if time.Since(start) > 900*time.Millisecond {
		t.Error("a refused connection should fail fast, not wait for the timeout")
	}
}

func TestAgainstRealHandler(t *testing.T) {
	h, err := server.NewHandler(time.Second, server.StubDispatch)
	if err != nil {
		t.Fatalf("NewHandler: %v", err)
	}
	addr, _ := startTestServer(t, func(conn net.Conn) {
		defer conn.Close() // the listener owns the conn in production
		h.Handle(conn)
	})
	c := dial(t, addr, time.Second)

	steps := []struct {
		req  protocol.Request
		want string
	}{
		{protocol.Request{Op: protocol.OpSet, Key: "a", Value: "b"}, "stored"},
		{protocol.Request{Op: protocol.OpGet, Key: "a"}, "test-value"},
		{protocol.Request{Op: protocol.OpDelete, Key: "a"}, "deleted"},
	}
	for i, s := range steps {
		resp, err := c.Do(s.req)
		if err != nil {
			t.Fatalf("step %d: %v", i, err)
		}
		if resp.Status != protocol.StatusOK || resp.Value != s.want {
			t.Errorf("step %d: resp = %+v, want OK %q", i, resp, s.want)
		}
	}

	// A rejected request is data, not a Go error: the server answered
	// correctly, so the client must stay healthy.
	resp, err := c.Do(protocol.Request{Op: protocol.OpGet}) // empty key
	if err != nil {
		t.Fatalf("invalid request: Do returned an error: %v", err)
	}
	if resp.Status != protocol.StatusBadRequest || resp.ID != 4 {
		t.Errorf("resp = %+v, want BAD_REQUEST with ID 4", resp)
	}

	if _, err := c.Do(getReq("a")); err != nil {
		t.Errorf("client should still work: %v", err)
	}
}