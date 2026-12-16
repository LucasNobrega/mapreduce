package worker

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/LucasNobrega/mapreduce"
	"github.com/LucasNobrega/mapreduce/internal/coordinator"
	"github.com/LucasNobrega/mapreduce/memory"
)

func TestWorkerWaitsAnIntervalPlusJitter(t *testing.T) {
	synctest.Test(t, workerWaitsAnIntervalPlusJitter)
}

func workerWaitsAnIntervalPlusJitter(t *testing.T) {
	coord := scripted(slices.Repeat([]coordinator.Assignment{{Kind: coordinator.WaitTask}}, 10)...)
	w := testWorker(coord, memory.NewInput(), memory.NewShuffle(), memory.NewOutput())
	w.WaitInterval = time.Second

	mustDo(t, w.Run(context.Background()))

	jittered := false
	for i := 1; i < len(coord.requestedAt); i++ {
		gap := coord.requestedAt[i].Sub(coord.requestedAt[i-1])
		if gap < time.Second || gap > 1500*time.Millisecond {
			t.Fatalf("waited %v between requests, want between 1s and 1.5s", gap)
		}
		jittered = jittered || gap > time.Second
	}
	if !jittered {
		t.Fatal("every wait was exactly 1s: no jitter") // odds of this with jitter: about 1 in 10^24
	}
}

func TestWorkerStopsWhenContextIsCancelled(t *testing.T) {
	synctest.Test(t, workerStopsWhenContextIsCancelled)
}

func workerStopsWhenContextIsCancelled(t *testing.T) {
	coord := scripted()
	coord.whenEmpty = coordinator.Assignment{Kind: coordinator.WaitTask} // wait forever
	w := testWorker(coord, memory.NewInput(), memory.NewShuffle(), memory.NewOutput())
	w.WaitInterval = time.Second
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	if err := w.Run(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("run = %v, want context.DeadlineExceeded", err)
	}
}

func TestWorkerReturnsWhenCoordinatorIsUnreachable(t *testing.T) {
	unreachable := errors.New("connection refused")
	coord := scripted()
	coord.requestErr = unreachable
	w := testWorker(coord, memory.NewInput(), memory.NewShuffle(), memory.NewOutput())

	if err := w.Run(context.Background()); !errors.Is(err, unreachable) {
		t.Fatalf("run = %v, want %v", err, unreachable)
	}
}

func TestWorkerReturnsWhenAReportCannotBeDelivered(t *testing.T) {
	unreachable := errors.New("connection refused")
	input := memory.NewInput([]mapreduce.KeyValue{{Key: "l0", Value: "a"}})
	coord := scripted(coordinator.Assignment{Kind: coordinator.MapTask, Split: "0", NReduce: 1}, coordinator.Assignment{Kind: coordinator.MapTask, Split: "0", NReduce: 1})
	coord.reportErr = unreachable
	w := testWorker(coord, input, memory.NewShuffle(), memory.NewOutput())

	if err := w.Run(context.Background()); !errors.Is(err, unreachable) {
		t.Fatalf("run = %v, want %v", err, unreachable)
	}
	if len(coord.requestedAt) != 1 {
		t.Fatalf("asked for %d tasks after a lost report, want to stop after 1", len(coord.requestedAt))
	}
}

func TestWorkersRunAJobThroughTheCoordinator(t *testing.T) {
	input := memory.NewInput(
		[]mapreduce.KeyValue{{Key: "l0", Value: "the cat"}, {Key: "l1", Value: "the dog"}},
		[]mapreduce.KeyValue{{Key: "l0", Value: "a cat"}},
	)
	splits, err := input.Splits()
	mustDo(t, err)
	c, err := coordinator.New(splits, 2, coordinator.Options{TaskTimeout: time.Minute})
	mustDo(t, err)
	shuffle, output := memory.NewShuffle(), memory.NewOutput()

	var wg sync.WaitGroup
	errs := make([]error, 3)
	for i := range errs {
		w := testWorker(LocalClient{Coordinator: c}, input, shuffle, output)
		wg.Go(func() { errs[i] = w.Run(context.Background()) })
	}
	wg.Wait()

	for _, err := range errs {
		mustDo(t, err)
	}
	assertDone(t, c)
	mustDo(t, c.Err())
	assertRecords(t, allResults(t, output, 2), []mapreduce.KeyValue{{Key: "a", Value: "1"}, {Key: "cat", Value: "2"}, {Key: "dog", Value: "1"}, {Key: "the", Value: "2"}})
}
