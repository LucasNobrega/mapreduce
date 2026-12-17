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
	"log/slog"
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

	// ID names this worker in its calls and its log, so the coordinator's log
	// can say which worker had which task.
	ID string

	// Logger is where the worker logs its tasks and retries (default: nowhere).
	Logger *slog.Logger

	// Rand is where the jitter of waits and retries comes from (default: the
	// global source). A seeded one makes a test's run repeatable. It is used
	// by Run's goroutine only.
	Rand *rand.Rand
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
			w.log().Info("job over, exiting")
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
	log := w.log().With("kind", a.Kind.String(), "task", a.Task, "attempt", a.Attempt)
	log.Debug("task started")
	location, err := w.runTask(ctx, a)
	if err != nil && ctx.Err() != nil {
		log.Debug("task abandoned", "error", err) // shutting down is not the task's fault: it times out instead
		return ctx.Err()
	}
	if err != nil {
		log.Warn("task failed", "error", err)
		return w.reportFailure(ctx, coordinator.Failure{Kind: a.Kind, Task: a.Task, Attempt: a.Attempt, Err: err.Error(), Worker: w.ID})
	}
	log.Debug("task done")
	return w.reportCompletion(ctx, coordinator.Completion{Kind: a.Kind, Task: a.Task, Attempt: a.Attempt, Location: location, Worker: w.ID})
}

// runTask runs a map or reduce task. A map task returns where its output was
// committed. A panic in user code or a plug-in fails the task, like an error.
func (w *Worker) runTask(ctx context.Context, a coordinator.Assignment) (location string, err error) {
	defer recoverAsError(&err)
	if a.Kind == coordinator.MapTask {
		return w.runMap(ctx, a)
	}
	return "", w.runReduce(ctx, a)
}

// log returns the worker's logger, which names the worker on every line.
func (w *Worker) log() *slog.Logger {
	if w.Logger == nil {
		return slog.New(slog.DiscardHandler)
	}
	return w.Logger.With("worker", w.ID)
}

// wait pauses for the wait interval plus up to 50% random jitter, so that
// idle workers don't all ask the coordinator again at the same moment.
func (w *Worker) wait(ctx context.Context) error {
	interval := w.WaitInterval
	if interval == 0 {
		interval = defaultWaitInterval
	}
	jitter := w.jitter(interval/2 + 1)

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(interval + jitter):
		return nil
	}
}

// jitter returns a random duration in [0, n).
func (w *Worker) jitter(n time.Duration) time.Duration {
	if w.Rand == nil {
		return rand.N(n)
	}
	return time.Duration(w.Rand.Int64N(int64(n)))
}
