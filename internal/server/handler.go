package server

import (
	"errors"
	"fmt"
	"net"
	"replicated-kv/internal/protocol"
	"replicated-kv/internal/transport"
	"time"
)

// Dispatch executes one validated request.The connection loop sets resp.ID itself, so implementations don't need to.
type Dispatch func(protocol.Request) protocol.Response

// the handler validates dispatch requests
type Handler struct {
	timeout  time.Duration
	dispatch Dispatch
}

func NewHandler(timeout time.Duration, dispatch Dispatch) (*Handler, error) {
	if timeout <= 0 {
		return nil, errors.New("timeout must be positive")
	}
	if dispatch == nil {
		return nil, errors.New("nil dispatch function")
	}
	return &Handler{
		timeout:  timeout,
		dispatch: dispatch,
	}, nil
}

func (h *Handler) Handle(conn net.Conn) {
	c, err := transport.NewConnection(conn, h.timeout)
	if err != nil {
		return
	}
	for {
		var req protocol.Request
		var resp protocol.Response
		if err := c.ReadRequest(&req); err != nil {
			if !errors.Is(err, protocol.ErrBadPayload) {
				//EOF, timeout,oversized frame...-->close
				return
			}
			resp = protocol.Response{Status: protocol.StatusBadRequest,      Value: "malformed request"}
		} else if err := validateRequest(req); err != nil {
			resp = protocol.Response{ID: req.ID, Status: protocol.StatusBadRequest, Value: err.Error()}
		} else {
			resp = h.dispatch(req)
			resp.ID = req.ID
		}   
		if err := c.WriteResponse(&resp); err != nil {
			return
		}
	}
}
//StubDispatch is a placeholder until storage exists
func StubDispathc(req protocol.Request) protocol.Response{
  var resp protocol.Response
	switch req.Op {
	case protocol.OpGet:
		resp.Status = protocol.StatusOK
		resp.Value = "test-value"

	case protocol.OpSet:
		resp.Status = protocol.StatusOK
		resp.Value = "stored"

	case protocol.OpDelete:
		resp.Status = protocol.StatusOK
		resp.Value = "deleted"

	default:
		resp.Status = protocol.StatusBadRequest
		resp.Value = "unknown operation"
	}
	return resp
}
func validateRequest(req protocol.Request) error {
	if req.ID == 0 {
		return errors.New("request ID cannot be zero")
	}
	if req.Key == "" {
		return errors.New("key cannot be empty")
	}
	switch req.Op {
	case protocol.OpGet, protocol.OpSet, protocol.OpDelete:
	default:
		return fmt.Errorf("unsupported operation: %q", req.Op)
	}
	if req.Op == protocol.OpSet && req.Value == "" {
		return errors.New("SET requires a value")
	}

	return nil
}
