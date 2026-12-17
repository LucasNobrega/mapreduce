package worker_test

import (
	"context"
	"errors"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/LucasNobrega/mapreduce"
	"github.com/LucasNobrega/mapreduce/internal/coordinator"
	"github.com/LucasNobrega/mapreduce/internal/remote"
	"github.com/LucasNobrega/mapreduce/internal/worker"
	"github.com/LucasNobrega/mapreduce/memory"
)

func TestWorkersRunAJob(t *testing.T) {
	for _, tr := range transports {
		t.Run(tr.name, func(t *testing.T) { workersRunAJob(t, tr) })
	}
}

func workersRunAJob(t *testing.T, tr transport) {
	input := memory.NewInput(
		[]mapreduce.KeyValue{{Key: "l0", Value: "the cat"}, {Key: "l1", Value: "the dog"}},
		[]mapreduce.KeyValue{{Key: "l0", Value: "a cat"}},
	)
	c := newCoordinator(t, input, 2, coordinator.Options{TaskTimeout: time.Minute})
	output := memory.NewOutput()

	errs := runWorkers(3, wordCount, input, output, tr.connect(t, c))

	for _, err := range errs {
		mustDo(t, err)
	}
	assertDone(t, c)
	mustDo(t, c.Err())
	assertRecords(t, allResults(t, output, 2), []mapreduce.KeyValue{{Key: "a", Value: "1"}, {Key: "cat", Value: "2"}, {Key: "dog", Value: "1"}, {Key: "the", Value: "2"}})
}

func TestAJobFailsWhenATaskKeepsFailing(t *testing.T) {
	for _, tr := range transports {
		t.Run(tr.name, func(t *testing.T) { aJobFailsWhenATaskKeepsFailing(t, tr) })
	}
}

func aJobFailsWhenATaskKeepsFailing(t *testing.T, tr transport) {
	input := memory.NewInput([]mapreduce.KeyValue{{Key: "l0", Value: "the cat"}})
	c := newCoordinator(t, input, 1, coordinator.Options{TaskTimeout: time.Minute, MaxAttempts: 2})
	failing := mapreduce.Job{Map: failingMap, Reduce: countValues}

	errs := runWorkers(2, failing, input, memory.NewOutput(), tr.connect(t, c))

	for _, err := range errs {
		mustDo(t, err) // told to exit, like after a success
	}
	assertDone(t, c)
	if err := c.Err(); err == nil || !strings.Contains(err.Error(), "bad record") {
		t.Fatalf("job error = %v, want the map error", err)
	}
}

func TestWorkerGivesUpWhenTheCoordinatorIsGone(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	mustDo(t, err)
	addr := l.Addr().String()
	mustDo(t, l.Close()) // nobody listens there now
	client := &remote.Client{Addr: addr}
	w := &worker.Worker{Coordinator: client, Job: wordCount, Input: memory.NewInput(), Shuffle: memory.NewShuffle(), Output: memory.NewOutput(), RetryFor: 300 * time.Millisecond}

	if err := w.Run(context.Background()); !errors.Is(err, worker.ErrUnreachable) {
		t.Fatalf("run = %v, want ErrUnreachable", err)
	}
}

// runWorkers runs n workers sharing one client until they all return, and
// returns what each returned.
func runWorkers(n int, job mapreduce.Job, input mapreduce.Input, output mapreduce.Output, client worker.CoordinatorClient) []error {
	shuffle := memory.NewShuffle()
	var wg sync.WaitGroup
	errs := make([]error, n)
	for i := range errs {
		w := &worker.Worker{Coordinator: client, Job: job, Input: input, Shuffle: shuffle, Output: output, WaitInterval: time.Millisecond}
		wg.Go(func() { errs[i] = w.Run(context.Background()) })
	}
	wg.Wait()
	return errs
}
