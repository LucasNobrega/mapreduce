// Package local runs a whole MapReduce job inside one process: a coordinator
// and a pool of worker goroutines. Use it for tests, small jobs, and to try a
// job out before running it on several machines.
package local

import (
	"context"
	"errors"
	"fmt"

	"github.com/LucasNobrega/mapreduce"
	"github.com/LucasNobrega/mapreduce/internal/coordinator"
	"github.com/LucasNobrega/mapreduce/internal/worker"
)

// Run runs job to the end and returns once every goroutine it started has
// exited, so the Output is final when it returns. It returns nil on success,
// the error of the task that failed too often, ctx's error if ctx ended first,
// or an error if every worker stopped before the job was over. After an error
// the Output may hold the results of some reduce tasks but not others.
//
// Cancelling ctx reaches Map and Reduce through their context, and the
// workers stop before the next record or key; a Map or Reduce that ignores
// its context and never returns makes Run wait forever.
func Run(ctx context.Context, job mapreduce.Job, cfg Config) error {
	if err := check(job, cfg); err != nil {
		return err
	}
	cfg = cfg.withDefaults()

	splits, err := cfg.Input.Splits()
	if err != nil {
		return err
	}
	c, err := coordinator.New(splits, cfg.Reduces, cfg.coordinatorOptions())
	if err != nil {
		return err
	}

	runCtx, stop := context.WithCancel(ctx)
	defer stop()
	workers := startPool(runCtx, stop, newWorkers(job, cfg, c))

	waitForTheEnd(c, workers)
	stop() // the job is over one way or another: tell the workers that are still waiting
	workers.wait()

	return outcome(ctx, c, workers)
}

// newWorkers builds cfg.Workers workers that share the coordinator and the plug-ins.
func newWorkers(job mapreduce.Job, cfg Config, c *coordinator.Coordinator) []*worker.Worker {
	workers := make([]*worker.Worker, cfg.Workers)
	for i := range workers {
		workers[i] = &worker.Worker{
			Coordinator: worker.LocalClient{Coordinator: c},
			Job:         job,
			Input:       cfg.Input,
			Shuffle:     cfg.Shuffle,
			Output:      cfg.Output,
			ID:          fmt.Sprintf("local-%d", i),
			Logger:      cfg.Logger,
		}
	}
	return workers
}

// waitForTheEnd blocks until the job ends or every worker has stopped. Workers
// stop by themselves when ctx is cancelled or one of them fails, so that case
// needs no watching of its own.
func waitForTheEnd(c *coordinator.Coordinator, workers *pool) {
	select {
	case <-c.Done():
	case <-workers.allExited():
	}
}

// outcome says how the run ended, once every worker has stopped. The job's own
// result comes first: a job that finished is not undone by a late cancellation.
func outcome(ctx context.Context, c *coordinator.Coordinator, workers *pool) error {
	select {
	case <-c.Done():
		return c.Err()
	default:
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := workers.firstErr(); err != nil {
		return err
	}
	return errors.New("local: every worker stopped before the job finished")
}
