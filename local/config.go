package local

import (
	"errors"
	"fmt"
	"log/slog"
	"runtime"
	"time"

	"github.com/LucasNobrega/mapreduce"
	"github.com/LucasNobrega/mapreduce/internal/coordinator"
	"github.com/LucasNobrega/mapreduce/memory"
)

// Config describes where a job reads, shuffles and writes, and how it runs.
type Config struct {
	Input   mapreduce.Input   // required
	Shuffle mapreduce.Shuffle // optional; nil means a new memory.Shuffle
	Output  mapreduce.Output  // required; results are read from here after Run returns

	Reduces int // number of reduce tasks; required, at least 1
	Workers int // worker goroutines; 0 means runtime.GOMAXPROCS(0)

	TaskTimeout time.Duration // 0 means 10s: a running attempt older than this is handed out again
	MaxAttempts int           // 0 means 4: failed attempts of one task before the job fails

	Logger *slog.Logger // optional; where the coordinator and the workers log (nil means nowhere)
}

// check returns an error for a job or config that cannot run.
func check(job mapreduce.Job, cfg Config) error {
	switch {
	case job.Map == nil || job.Reduce == nil:
		return errors.New("local: the job needs both Map and Reduce")
	case cfg.Input == nil:
		return errors.New("local: Config.Input is required")
	case cfg.Output == nil:
		return errors.New("local: Config.Output is required")
	case cfg.Reduces < 1:
		return fmt.Errorf("local: Config.Reduces must be at least 1, got %d", cfg.Reduces)
	case cfg.Workers < 0:
		return fmt.Errorf("local: Config.Workers must not be negative, got %d", cfg.Workers)
	}
	return nil
}

// withDefaults fills in the optional fields that were left zero.
func (cfg Config) withDefaults() Config {
	if cfg.Shuffle == nil {
		cfg.Shuffle = memory.NewShuffle()
	}
	if cfg.Workers == 0 {
		cfg.Workers = runtime.GOMAXPROCS(0)
	}
	return cfg
}

func (cfg Config) coordinatorOptions() coordinator.Options {
	return coordinator.Options{TaskTimeout: cfg.TaskTimeout, MaxAttempts: cfg.MaxAttempts, Logger: cfg.Logger}
}
