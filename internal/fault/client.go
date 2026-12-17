package fault

import (
	"context"

	"github.com/LucasNobrega/mapreduce/internal/coordinator"
	"github.com/LucasNobrega/mapreduce/internal/worker"
)

// Client wraps a worker's coordinator client. Its calls can be delayed, lost
// on the way, or have their reply lost; the worker can be killed once it is
// given a task, or instead of reporting one done.
func (f *Injector) Client(c worker.CoordinatorClient) worker.CoordinatorClient {
	return client{f: f, next: c}
}

type client struct {
	f    *Injector
	next worker.CoordinatorClient
}

func (c client) RequestTask(ctx context.Context, id string) (coordinator.Assignment, error) {
	if err := c.f.beforeCall(ctx, "RequestTask"); err != nil {
		return coordinator.Assignment{}, err
	}
	a, err := c.next.RequestTask(ctx, id)
	if err := c.f.afterCall("RequestTask", err); err != nil {
		return coordinator.Assignment{}, err
	}
	if isTask(a.Kind) && c.f.killIf(c.f.rates.KillOnAssign) {
		return coordinator.Assignment{}, ErrKilled // the task is assigned, and nobody will run it
	}
	return a, nil
}

func (c client) ReportCompletion(ctx context.Context, done coordinator.Completion) error {
	if c.f.killIf(c.f.rates.KillBeforeReport) {
		return ErrKilled // the output is committed, and the coordinator never hears of it
	}
	if err := c.f.beforeCall(ctx, "ReportCompletion"); err != nil {
		return err
	}
	return c.f.afterCall("ReportCompletion", c.next.ReportCompletion(ctx, done))
}

func (c client) ReportFailure(ctx context.Context, failure coordinator.Failure) error {
	if err := c.f.beforeCall(ctx, "ReportFailure"); err != nil {
		return err
	}
	return c.f.afterCall("ReportFailure", c.next.ReportFailure(ctx, failure))
}

func isTask(kind coordinator.TaskKind) bool {
	return kind == coordinator.MapTask || kind == coordinator.ReduceTask
}
