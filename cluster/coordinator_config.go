package cluster

import (
	"errors"
	"fmt"
	"log/slog"
	"net"
	"time"

	"github.com/LucasNobrega/mapreduce"
	"github.com/LucasNobrega/mapreduce/internal/coordinator"
)

const defaultLinger = 3 * time.Second

// CoordinatorConfig describes the job a coordinator hands out, and where.
type CoordinatorConfig struct {
	// Listener is where workers connect; required. RunCoordinator closes it.
	// Listening is left to the caller, so it knows the address before the
	// job starts (useful with port 0).
	Listener net.Listener

	Input   mapreduce.Input // required: the coordinator lists its splits, one map task each
	Reduces int             // number of reduce tasks; required, at least 1 (the coordinator checks)

	TaskTimeout time.Duration // 0 means 10s: a running attempt older than this is handed out again
	MaxAttempts int           // 0 means 4: failed attempts of one task before the job fails

	// Linger is how long the coordinator keeps telling workers to exit after
	// the job ends, so that idle workers hear it (default 3s).
	Linger time.Duration

	Logger *slog.Logger // optional; where the coordinator logs what happens to tasks (nil means nowhere)
}

func (cfg CoordinatorConfig) check() error {
	switch {
	case cfg.Listener == nil:
		return errors.New("cluster: CoordinatorConfig.Listener is required")
	case cfg.Input == nil:
		return errors.New("cluster: CoordinatorConfig.Input is required")
	case cfg.Linger < 0:
		return fmt.Errorf("cluster: CoordinatorConfig.Linger must not be negative, got %v", cfg.Linger)
	}
	return nil
}

func (cfg CoordinatorConfig) linger() time.Duration {
	if cfg.Linger == 0 {
		return defaultLinger
	}
	return cfg.Linger
}

func (cfg CoordinatorConfig) coordinatorOptions() coordinator.Options {
	return coordinator.Options{TaskTimeout: cfg.TaskTimeout, MaxAttempts: cfg.MaxAttempts, Logger: cfg.Logger}
}
