package worker

import (
	"context"

	"github.com/LucasNobrega/mapreduce/internal/coordinator"
)

// CoordinatorClient is the worker's view of the coordinator, whether it is
// called in the same process or over the network.
type CoordinatorClient interface {
	RequestTask(ctx context.Context) (coordinator.Assignment, error)
	ReportCompletion(ctx context.Context, done coordinator.Completion) error
	ReportFailure(ctx context.Context, f coordinator.Failure) error
}
