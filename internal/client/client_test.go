package client

import (
    "net"
    "testing"
    "time"

    "replicated-kv/internal/protocol"
    "replicated-kv/internal/transport"
)

// Starts a local TCP server and returns its address.
func startTestServer(t *testing.T, handler func(net.Conn)) string {
    t.Helper()

    ln, err := net.Listen("tcp", "127.0.0.1:0")
    if err != nil {
        t.Fatalf("listen: %v", err)
    }

    t.Cleanup(func() {
        ln.Close()
    })

    go func() {
        for {
            conn, err := ln.Accept()
            if err != nil {
                return
            }

            go handler(conn)
        }
    }()

    return ln.Addr().String()
}

// Reads one request and sends a matching response.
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

        resp := protocol.Response{
            ID:     req.ID,
            Status: protocol.StatusOK,
            Value:  "received",
        }

        if err := tc.WriteResponse(&resp); err != nil {
            return
        }
    }
}