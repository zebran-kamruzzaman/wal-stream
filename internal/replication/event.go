package replication

import (
	"context"
	"time"
)

// ChangeEvent is the decoded representation of a single row-level change.
type ChangeEvent struct {
	Schema    string         `json:"schema"`
	Table     string         `json:"table"`
	Operation string         `json:"operation"`
	Before    map[string]any `json:"before,omitempty"`
	After     map[string]any `json:"after,omitempty"`
	LSN       uint64         `json:"lsn"`
	Timestamp time.Time      `json:"timestamp"`
}

// Sink receives decoded change events.
// Implement this interface to add a new output target.
type Sink interface {
	Send(ctx context.Context, event ChangeEvent) error
	Close() error
}
