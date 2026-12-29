package server

import (
	"testing"

	"replicated-kv/internal/protocol"
	"replicated-kv/internal/storage"
)

func newTestDispatch(t *testing.T) Dispatch {
	t.Helper()
	d, err := NewDispatch(storage.New())
	if err != nil {
		t.Fatalf("NewDispatch: %v", err)
	}
	return d
}

// mk builds a request. The ID is non-zero so the "dispatch does not set the
// ID" test is meaningful.
func mk(op protocol.Operation, key, value string) protocol.Request {
	return protocol.Request{ID: 1, Op: op, Key: key, Value: value}
}

func TestNewDispatchNilStore(t *testing.T) {
	if d, err := NewDispatch(nil); err == nil || d != nil {
		t.Errorf("NewDispatch(nil) = %v, %v; want nil, error", d, err)
	}
}

func TestSetThenGet(t *testing.T) {
	d := newTestDispatch(t)

	if resp := d(mk(protocol.OpSet, "a", "1")); resp.Status != protocol.StatusOK {
		t.Fatalf("SET status = %q, want OK", resp.Status)
	}
	resp := d(mk(protocol.OpGet, "a", ""))
	if resp.Status != protocol.StatusOK || resp.Value != "1" {
		t.Errorf("GET = %+v, want OK with value 1", resp)
	}
}

func TestGetMissing(t *testing.T) {
	d := newTestDispatch(t)

	if resp := d(mk(protocol.OpGet, "nope", "")); resp.Status != protocol.StatusNotFound {
		t.Errorf("status = %q, want NOT_FOUND", resp.Status)
	}
}

func TestOverwrite(t *testing.T) {
	d := newTestDispatch(t)
	d(mk(protocol.OpSet, "a", "1"))
	d(mk(protocol.OpSet, "a", "2"))

	if resp := d(mk(protocol.OpGet, "a", "")); resp.Value != "2" {
		t.Errorf("GET value = %q, want 2", resp.Value)
	}
}

func TestDeleteThenGet(t *testing.T) {
	d := newTestDispatch(t)
	d(mk(protocol.OpSet, "a", "1"))

	if resp := d(mk(protocol.OpDelete, "a", "")); resp.Status != protocol.StatusOK {
		t.Fatalf("DELETE status = %q, want OK", resp.Status)
	}
	if resp := d(mk(protocol.OpGet, "a", "")); resp.Status != protocol.StatusNotFound {
		t.Errorf("GET after DELETE status = %q, want NOT_FOUND", resp.Status)
	}
}

func TestDeleteMissingIsOK(t *testing.T) {
	d := newTestDispatch(t)

	if resp := d(mk(protocol.OpDelete, "nope", "")); resp.Status != protocol.StatusOK {
		t.Errorf("status = %q, want OK (delete is idempotent)", resp.Status)
	}
}

func TestDispatchLeavesIDToTheLoop(t *testing.T) {
	d := newTestDispatch(t)

	for _, op := range []protocol.Operation{protocol.OpSet, protocol.OpGet, protocol.OpDelete} {
		if resp := d(mk(op, "a", "1")); resp.ID != 0 {
			t.Errorf("%s: resp.ID = %d, want 0 (the connection loop sets it)", op, resp.ID)
		}
	}
}

func TestIndependentStores(t *testing.T) {
	d1 := newTestDispatch(t)
	d2 := newTestDispatch(t)
	d1(mk(protocol.OpSet, "a", "1"))

	if resp := d2(mk(protocol.OpGet, "a", "")); resp.Status != protocol.StatusNotFound {
		t.Errorf("second dispatch sees the first one's data: %+v", resp)
	}
}

func TestUnknownOperationIsNotOK(t *testing.T) {
	d := newTestDispatch(t)

	if resp := d(mk("NOPE", "a", "")); resp.Status == protocol.StatusOK {
		t.Errorf("unknown operation returned OK")
	}
}