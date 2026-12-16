// Package worker runs map and reduce tasks for a coordinator until told to exit.
//
// A map task reads one input split, calls Map on every record, and writes the
// output to the shuffle: one partition per reduce task, each sorted by key.
// A reduce task merges its partition from every map task's output, calls
// Reduce once per key in key order, and writes the result to the output.
package worker

import (
	"context"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/LucasNobrega/mapreduce"
	"github.com/LucasNobrega/mapreduce/internal/coordinator"
)

const defaultWaitInterval = 100 * time.Millisecond

type Worker struct {
	Coordinator CoordinatorClient
	Job         mapreduce.Job
	Input       mapreduce.Input
	Shuffle     mapreduce.Shuffle
	Output      mapreduce.Output

	// WaitInterval is how long to wait when the coordinator has no task free,
	// plus up to 50% random jitter (default 100ms).
	WaitInterval time.Duration

	// RetryFor is how long a call that keeps failing with ErrUnreachable is
	// tried again, with growing waits, before Run gives up (default 10s).
	RetryFor time.Duration
}

// Run asks for tasks and runs them until the coordinator says the job is over.
// A task that fails is reported, and the worker carries on. A call that can't
// reach the coordinator is tried again for up to RetryFor. Run returns nil
// when told to exit, ctx's error when ctx ends, and the client's error when
// the coordinator turns a call down or stays unreachable.
func (w *Worker) Run(ctx context.Context) error {
	for {
		a, err := w.requestTask(ctx)
		if err != nil {
			return err
		}

		switch a.Kind {
		case coordinator.MapTask, coordinator.ReduceTask:
			err = w.runAndReport(ctx, a)
		case coordinator.WaitTask:
			err = w.wait(ctx)
		case coordinator.ExitTask:
			return nil
		default:
			err = fmt.Errorf("worker: unknown assignment kind %v", a.Kind)
		}
		if err != nil {
			return err
		}
	}
}

// runAndReport runs one task and tells the coordinator how it went.
func (w *Worker) runAndReport(ctx context.Context, a coordinator.Assignment) error {
	location, err := w.runTask(a)
	if err != nil {
		return w.reportFailure(ctx, coordinator.Failure{Kind: a.Kind, Task: a.Task, Attempt: a.Attempt, Err: err.Error()})
	}
	return w.reportCompletion(ctx, coordinator.Completion{Kind: a.Kind, Task: a.Task, Attempt: a.Attempt, Location: location})
}

// runTask runs a map or reduce task. A map task returns where its output was
// committed. A panic in user code or a plug-in fails the task, like an error.
func (w *Worker) runTask(a coordinator.Assignment) (location string, err error) {
	defer recoverAsError(&err)
	if a.Kind == coordinator.MapTask {
		return w.runMap(a)
	}
	return "", w.runReduce(a)
}

// wait pauses for the wait interval plus up to 50% random jitter, so that
// idle workers don't all ask the coordinator again at the same moment.
func (w *Worker) wait(ctx context.Context) error {
	interval := w.WaitInterval
	if interval == 0 {
		interval = defaultWaitInterval
	}
	jitter := rand.N(interval/2 + 1)

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(interval + jitter):
		return nil
	}
}
