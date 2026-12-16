package mapreduce

import (
	"context"
	"fmt"
	"math/rand/v2"
	"time"
)

// A worker asks the coordinator for tasks and runs them until told to exit.
//
// A map task reads one input split, calls Map on every record, and writes the
// output to the shuffle: one partition per reduce task, each sorted by key.
// A reduce task merges its partition from every map task's output, calls
// Reduce once per key in key order, and writes the result to the output.

const defaultWaitInterval = 100 * time.Millisecond

type worker struct {
	coordinator coordinatorClient
	job         Job
	input       Input
	shuffle     Shuffle
	output      Output

	// waitInterval is how long to wait when the coordinator has no task free,
	// plus up to 50% random jitter (default 100ms).
	waitInterval time.Duration
}

// run asks for tasks and runs them until the coordinator says the job is over.
// A task that fails is reported, and the worker carries on. run returns nil
// when told to exit, ctx's error when ctx ends, and the client's error when
// the coordinator cannot be reached.
func (w *worker) run(ctx context.Context) error {
	for {
		a, err := w.coordinator.requestTask(ctx)
		if err != nil {
			return err
		}

		switch a.Kind {
		case mapTask, reduceTask:
			err = w.runAndReport(ctx, a)
		case waitTask:
			err = w.wait(ctx)
		case exitTask:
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
func (w *worker) runAndReport(ctx context.Context, a assignment) error {
	location, err := w.runTask(a)
	if err != nil {
		return w.coordinator.reportFailure(ctx, failure{Kind: a.Kind, Task: a.Task, Attempt: a.Attempt, Err: err.Error()})
	}
	return w.coordinator.reportCompletion(ctx, completion{Kind: a.Kind, Task: a.Task, Attempt: a.Attempt, Location: location})
}

// runTask runs a map or reduce task. A map task returns where its output was committed.
func (w *worker) runTask(a assignment) (location string, err error) {
	if a.Kind == mapTask {
		return w.runMap(a)
	}
	return "", w.runReduce(a)
}

// wait pauses for the wait interval plus up to 50% random jitter, so that
// idle workers don't all ask the coordinator again at the same moment.
func (w *worker) wait(ctx context.Context) error {
	interval := orDefault(w.waitInterval, defaultWaitInterval)
	jitter := rand.N(interval/2 + 1)

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(interval + jitter):
		return nil
	}
}
