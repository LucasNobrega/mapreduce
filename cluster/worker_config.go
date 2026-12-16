package cluster

import (
	"errors"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/LucasNobrega/mapreduce"
)

// WorkerConfig describes where a worker finds its coordinator and the job's data.
type WorkerConfig struct {
	Coordinator string // the coordinator's address, host:port; required

	// The plug-ins, all required. They must reach the same data on every
	// worker: a memory shuffle, say, can't cross processes.
	Input   mapreduce.Input
	Shuffle mapreduce.Shuffle
	Output  mapreduce.Output

	// RetryFor is how long a call that can't reach the coordinator is tried
	// again before the worker gives up (default 10s).
	RetryFor time.Duration

	// ID names the worker in its calls and in both sides' logs (default
	// <hostname>-<pid>, which says which machine and process to look at).
	ID string

	Logger *slog.Logger // optional; where the worker logs its tasks and retries (nil means nowhere)
}

// id returns cfg.ID, or <hostname>-<pid> if it is empty.
func (cfg WorkerConfig) id() string {
	if cfg.ID != "" {
		return cfg.ID
	}
	host, err := os.Hostname()
	if err != nil {
		host = "unknown-host"
	}
	return fmt.Sprintf("%s-%d", host, os.Getpid())
}

func (cfg WorkerConfig) check(job mapreduce.Job) error {
	switch {
	case job.Map == nil || job.Reduce == nil:
		return errors.New("cluster: the job needs both Map and Reduce")
	case cfg.Coordinator == "":
		return errors.New("cluster: WorkerConfig.Coordinator is required")
	case cfg.Input == nil || cfg.Shuffle == nil || cfg.Output == nil:
		return errors.New("cluster: WorkerConfig.Input, Shuffle and Output are all required")
	case cfg.RetryFor < 0:
		return fmt.Errorf("cluster: WorkerConfig.RetryFor must not be negative, got %v", cfg.RetryFor)
	}
	return nil
}
