package worker

import (
	"context"
	"errors"

	"github.com/LucasNobrega/mapreduce/internal/coordinator"
)

// The coordinator calls below are tried again while they fail with
// ErrUnreachable. Asking for a task again is safe: if the first answer was
// lost, that attempt is handed out again once it times out. Sending a report
// again is safe because the coordinator ignores repeats.

func (w *Worker) requestTask(ctx context.Context) (coordinator.Assignment, error) {
	retry := newRetry(w.RetryFor, w.jitter, w.log())
	for {
		a, err := w.Coordinator.RequestTask(ctx, w.ID)
		if !errors.Is(err, ErrUnreachable) {
			return a, err
		}
		if err := retry.wait(ctx, err); err != nil {
			return coordinator.Assignment{}, err
		}
	}
}

func (w *Worker) reportCompletion(ctx context.Context, done coordinator.Completion) error {
	retry := newRetry(w.RetryFor, w.jitter, w.log())
	for {
		err := w.Coordinator.ReportCompletion(ctx, done)
		if !errors.Is(err, ErrUnreachable) {
			return err
		}
		if err := retry.wait(ctx, err); err != nil {
			return err
		}
	}
}

func (w *Worker) reportFailure(ctx context.Context, f coordinator.Failure) error {
	retry := newRetry(w.RetryFor, w.jitter, w.log())
	for {
		err := w.Coordinator.ReportFailure(ctx, f)
		if !errors.Is(err, ErrUnreachable) {
			return err
		}
		if err := retry.wait(ctx, err); err != nil {
			return err
		}
	}
}
