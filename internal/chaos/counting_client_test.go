package chaos_test

import (
	"context"
	"sync"

	"github.com/LucasNobrega/mapreduce/internal/coordinator"
	"github.com/LucasNobrega/mapreduce/internal/worker"
)

// countingClient sits between the fault injectors and the coordinator, and
// remembers which attempts of each task reported a completion that arrived.
type countingClient struct {
	worker.CoordinatorClient

	mu        sync.Mutex
	completed map[taskID]map[int]bool // task -> attempts that reported it done
}

type taskID struct {
	kind coordinator.TaskKind
	task int
}

func newCountingClient(c *coordinator.Coordinator) *countingClient {
	return &countingClient{CoordinatorClient: worker.LocalClient{Coordinator: c}, completed: make(map[taskID]map[int]bool)}
}

func (c *countingClient) ReportCompletion(ctx context.Context, done coordinator.Completion) error {
	c.mu.Lock()
	id := taskID{done.Kind, done.Task}
	if c.completed[id] == nil {
		c.completed[id] = make(map[int]bool)
	}
	c.completed[id][done.Attempt] = true
	c.mu.Unlock()
	return c.CoordinatorClient.ReportCompletion(ctx, done)
}

// completedTwice counts the tasks that two or more attempts finished.
func (c *countingClient) completedTwice() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, attempts := range c.completed {
		if len(attempts) > 1 {
			n++
		}
	}
	return n
}
