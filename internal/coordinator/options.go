package coordinator

import (
	"log/slog"
	"time"
)

// Options tunes the coordinator. The zero value means the defaults.
type Options struct {
	TaskTimeout time.Duration // a running attempt older than this is handed out again (default 10s)
	MaxAttempts int           // failed attempts of one task before the whole job fails (default 4)
	Logger      *slog.Logger  // where the coordinator logs what happens to tasks (default: nowhere)
}

const (
	defaultTaskTimeout = 10 * time.Second
	defaultMaxAttempts = 4
)

// orDefault returns v, or def if v is the zero value.
func orDefault[T comparable](v, def T) T {
	var zero T
	if v == zero {
		return def
	}
	return v
}
