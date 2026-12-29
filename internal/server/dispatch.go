package server

import (
	"errors"

	"replicated-kv/internal/protocol"
	"replicated-kv/internal/storage"
)

// NewDispatch returns a Dispatch backed by store. The connection loop has
// already validated the request and sets resp.ID itself, so this only maps
// operations to store calls.
func NewDispatch(store *storage.Store) (Dispatch, error) {
	if store == nil {
		return nil, errors.New("nil storage store")
	}
	return func(req protocol.Request) protocol.Response {
		switch req.Op {
		case protocol.OpGet:
			value, found := store.Get(req.Key)
			if !found {
				return protocol.Response{Status: protocol.StatusNotFound, Value: "key not found"}
			}
			return protocol.Response{Status: protocol.StatusOK, Value: value}

		case protocol.OpSet:
			store.Set(req.Key, req.Value)
			return protocol.Response{Status: protocol.StatusOK}

		case protocol.OpDelete:
			store.Delete(req.Key)
			return protocol.Response{Status: protocol.StatusOK}

		default:
			// Unreachable through the server: validateRequest rejects unknown
			// operations first. If it fires, the bug is ours, not the client's.
			return protocol.Response{Status: protocol.StatusError, Value: "unknown operation"}
		}
	}, nil
}