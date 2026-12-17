package cluster

import (
	"context"

	"github.com/LucasNobrega/mapreduce"
	"github.com/LucasNobrega/mapreduce/internal/remote"
	"github.com/LucasNobrega/mapreduce/internal/worker"
)

// RunWorker connects to the coordinator at cfg.Coordinator and runs the job's
// tasks until the coordinator says the job is over (it returns nil), ctx ends
// (ctx's error), or the coordinator turns a call down or can't be reached for
// cfg.RetryFor (that error). A task that fails is reported and doesn't stop
// the worker.
func RunWorker(ctx context.Context, job mapreduce.Job, cfg WorkerConfig) error {
	if err := cfg.check(job); err != nil {
		return err
	}
	client := &remote.Client{Addr: cfg.Coordinator}
	defer closeClient(client)

	w := &worker.Worker{
		Coordinator: client,
		Job:         job,
		Input:       cfg.Input,
		Shuffle:     cfg.Shuffle,
		Output:      cfg.Output,
		RetryFor:    cfg.RetryFor,
		ID:          cfg.id(),
		Logger:      cfg.Logger,
	}
	return w.Run(ctx)
}

// closeClient closes the worker's connection. Its error changes nothing: the
// worker is done with the coordinator either way.
func closeClient(c *remote.Client) {
	_ = c.Close()
}
