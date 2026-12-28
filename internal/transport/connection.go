package transport

import (
	"fmt"
	"net"
	"replicated-kv/internal/protocol"
	"time"
)

type Connection struct {
	conn    net.Conn
	timeout time.Duration
}

func NewConnection(conn net.Conn, timeout time.Duration) (*Connection, error) {
	if conn == nil {
		return nil, fmt.Errorf("nil TCP connection")
	}
	if timeout <= 0 {
		return nil, fmt.Errorf("timeout must be positif")
	}
	return &Connection{
		conn:    conn,
		timeout: timeout,
	}, nil
}

// generalize to ReadMessage/WriteMessage when Raft peers share this transport
func (c *Connection) ReadRequest(req *protocol.Request) error {
	if err := c.conn.SetReadDeadline(time.Now().Add(c.timeout)); err != nil {
		return fmt.Errorf("setting read deadline: %w", err)
	}
	if err := protocol.ReadFrame(c.conn, req); err != nil {
		return fmt.Errorf("reading request:%w", err)
	}
	return nil
}
func (c *Connection) WriteResponse(resp *protocol.Response) error {
	if err := c.conn.SetWriteDeadline(time.Now().Add(c.timeout)); err != nil {
		return fmt.Errorf("setting write deadline: %w", err)
	}
	if err := protocol.WriteFrame(c.conn, resp); err != nil {
		return fmt.Errorf("writing response: %w", err)
	}

	return nil
}
func (c *Connection) WriteRequest(req *protocol.Request) error {
	if err := c.conn.SetWriteDeadline(time.Now().Add(c.timeout)); err != nil {
		return fmt.Errorf("setting write request deadline: %w", err)
	}
	if err := protocol.WriteFrame(c.conn, req); err != nil {
		return fmt.Errorf("writing request:%w", err)
	}
	return nil
}
func (c *Connection) ReadResponse(resp *protocol.Response) error {
	if err := c.conn.SetReadDeadline(time.Now().Add(c.timeout)); err != nil {
		return fmt.Errorf("reading response:%w", err)
	}
	if err := protocol.ReadFrame(c.conn, resp); err != nil {
		return fmt.Errorf("reading response:%w", err)
	}
	return nil
}
func (c *Connection) Close() error {
	return c.conn.Close()
}
