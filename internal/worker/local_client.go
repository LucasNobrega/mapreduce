package worker

import (
	"context"

	"github.com/LucasNobrega/mapreduce/internal/coordinator"
)

// LocalClient calls a coordinator directly, for tests and single-process jobs.
type LocalClient struct {
	Coordinator *coordinator.Coordinator
}

func (l LocalClient) RequestTask(ctx context.Context, worker string) (coordinator.Assignment, error) {
	if err := ctx.Err(); err != nil {
		return coordinator.Assignment{}, err
	}
	return l.Coordinator.RequestTask(worker), nil
}

func (l LocalClient) ReportCompletion(ctx context.Context, done coordinator.Completion) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return l.Coordinator.ReportCompletion(done)
}

func (l LocalClient) ReportFailure(ctx context.Context, f coordinator.Failure) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return l.Coordinator.ReportFailure(f)
}
