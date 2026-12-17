package fault_test

import (
	"context"

	"github.com/LucasNobrega/mapreduce/internal/coordinator"
)

// recordingClient answers every request with the same assignment, and records
// every call that reaches it.
type recordingClient struct {
	assignment  coordinator.Assignment
	requests    int
	completions []coordinator.Completion
	failures    []coordinator.Failure
}

func (c *recordingClient) RequestTask(ctx context.Context, worker string) (coordinator.Assignment, error) {
	c.requests++
	return c.assignment, nil
}

func (c *recordingClient) ReportCompletion(ctx context.Context, done coordinator.Completion) error {
	c.completions = append(c.completions, done)
	return nil
}

func (c *recordingClient) ReportFailure(ctx context.Context, f coordinator.Failure) error {
	c.failures = append(c.failures, f)
	return nil
}

func (c *recordingClient) calls() int {
	return c.requests + len(c.completions) + len(c.failures)
}
