package client

import (
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	"replicated-kv/internal/protocol"
	"replicated-kv/internal/transport"
)

var (
	// ErrClosed is returned after Close, and once a failure has broken the
	// client. When broken, the error also wraps the original cause.
	ErrClosed = errors.New("client closed")

	// ErrRejected means the server could not decode the request (BAD_REQUEST
	// with ID 0). That one call failed; the client stays usable.
	ErrRejected = errors.New("request rejected by server")
)

// Client is one persistent connection. It is safe for concurrent use; the
// whole exchange (assign ID, write request, read response) happens under one
// lock, so calls are serialized.
type Client struct {
	mu     sync.Mutex
	conn   *transport.Connection
	nextID uint64
	err    error // nil while healthy; why the client stopped being usable
}

// Dial connects with a connect timeout. timeout is also the per-read and
// per-write deadline on the connection.
func Dial(addr string, timeout time.Duration) (*Client, error) {
	if timeout <= 0 {
		return nil, errors.New("timeout must be positive")
	}
	d := net.Dialer{Timeout: timeout}
	nc, err := d.Dial("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("dial %s: %w", addr, err)
	}
	tc, err := transport.NewConnection(nc, timeout)
	if err != nil {
		nc.Close()
		return nil, err
	}
	return &Client{conn: tc, nextID: 1}, nil
}

// Do sends one request and waits for its response. Any ID set by the caller
// is ignored. A non-nil error means there is no usable response. A well-formed
// reply with the right ID is returned as data, whatever its Status.
func (cl *Client) Do(req protocol.Request) (protocol.Response, error) {
	cl.mu.Lock()
	defer cl.mu.Unlock()

	if cl.err != nil {
		return protocol.Response{}, cl.err
	}

	req.ID = cl.nextID
	cl.nextID++

	if err := cl.conn.WriteRequest(&req); err != nil {
		return protocol.Response{}, cl.fail(fmt.Errorf("write request: %w", err))
	}

	var resp protocol.Response
	if err := cl.conn.ReadResponse(&resp); err != nil {
		return protocol.Response{}, cl.fail(fmt.Errorf("read response: %w", err))
	}

	switch {
	case resp.ID == req.ID:
		return resp, nil
	case resp.ID == 0 && resp.Status == protocol.StatusBadRequest:
		// The server could not decode our request but the stream is still in
		// sync: this call fails, the connection stays healthy.
		return protocol.Response{}, fmt.Errorf("%w: %s", ErrRejected, resp.Value)
	default:
		return protocol.Response{}, cl.fail(
			fmt.Errorf("response ID %d does not match request ID %d", resp.ID, req.ID))
	}
}

// fail marks the client unusable and closes the connection. The caller must
// hold cl.mu and must have checked that cl.err is nil.
func (cl *Client) fail(cause error) error {
	cl.err = fmt.Errorf("%w: %w", ErrClosed, cause)
	cl.conn.Close()
	return cl.err
}

// Close is idempotent and safe on a broken client. It waits for any request
// in flight, which can take up to two timeouts.
func (cl *Client) Close() error {
	cl.mu.Lock()
	defer cl.mu.Unlock()

	if cl.err != nil {
		return nil // already closed, or broken (and then already closed)
	}
	cl.err = ErrClosed
	return cl.conn.Close()
}