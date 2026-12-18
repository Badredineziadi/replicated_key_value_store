package protocol

type Operation string

const (
	OpGet    Operation = "GET"
	OpSet    Operation = "SET"
	OpDelete Operation = "DELETE"
)

type Status string

const (
	StatusOK         Status = "OK"
	StatusNotFound   Status = "NOT_FOUND"
	StatusBadRequest Status = "BAD_REQUEST"
	StatusError      Status = "ERROR"
	StatusNotLeader  Status = "NOT_LEADER"
)

type Request struct {
	ID    uint64    `json:"id"`
	Op    Operation `json:"op"`
	Key   string    `json:"key"`
	Value string    `json:"value,omitempty"`
}
type Response struct {
	ID     uint64 `json:"id"`
	Status Status `json:"status"`
	Value  string `json:"value,omitempty"`
	Leader string `json:"leader,omitempty"`
}
