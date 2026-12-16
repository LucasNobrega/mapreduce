package worker

import (
	"context"
	"errors"

	"github.com/LucasNobrega/mapreduce/internal/coordinator"
)

// ErrUnreachable marks a call that failed on the way to the coordinator or
// back, rather than one the coordinator turned down. A client wraps network
// errors with it, and the worker tries those calls again.
var ErrUnreachable = errors.New("coordinator unreachable")

// CoordinatorClient is the worker's view of the coordinator, whether it is
// called in the same process or over the network. A call that may not have
// reached the coordinator returns an error wrapping ErrUnreachable; the worker
// may then send it again, so the coordinator must treat a repeated report as
// a no-op. worker is the asking worker's ID, for the coordinator's log.
type CoordinatorClient interface {
	RequestTask(ctx context.Context, worker string) (coordinator.Assignment, error)
	ReportCompletion(ctx context.Context, done coordinator.Completion) error
	ReportFailure(ctx context.Context, f coordinator.Failure) error
}
