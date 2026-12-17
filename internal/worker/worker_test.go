package worker

import (
	"context"
	"errors"
	"math/rand/v2"
	"slices"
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

func TestWorkerReturnsARejectedRequestAtOnce(t *testing.T) {
	rejected := errors.New("coordinator: no such job")
	coord := scripted()
	coord.requestErr = rejected
	w := testWorker(coord, memory.NewInput(), memory.NewShuffle(), memory.NewOutput())

	if err := w.Run(context.Background()); !errors.Is(err, rejected) {
		t.Fatalf("run = %v, want %v", err, rejected)
	}
	if len(coord.requestedAt) != 1 {
		t.Fatalf("asked %d times, want 1: only unreachable calls are retried", len(coord.requestedAt))
	}
}

func TestWorkerReturnsARejectedReportAtOnce(t *testing.T) {
	rejected := errors.New("coordinator: map task 0 does not exist")
	input := memory.NewInput([]mapreduce.KeyValue{{Key: "l0", Value: "a"}})
	coord := scripted(coordinator.Assignment{Kind: coordinator.MapTask, Split: "0", NReduce: 1}, coordinator.Assignment{Kind: coordinator.MapTask, Split: "0", NReduce: 1})
	coord.reportErr = rejected
	w := testWorker(coord, input, memory.NewShuffle(), memory.NewOutput())

	if err := w.Run(context.Background()); !errors.Is(err, rejected) {
		t.Fatalf("run = %v, want %v", err, rejected)
	}
	if len(coord.requestedAt) != 1 || len(coord.completions) != 1 {
		t.Fatalf("asked %d times and reported %d times after a rejected report, want 1 and 1", len(coord.requestedAt), len(coord.completions))
	}
}

func TestWorkersWithTheSameRandPauseTheSame(t *testing.T) {
	synctest.Test(t, workersWithTheSameRandPauseTheSame)
}

// Seeded jitter lets a chaos test replay a run: waits and retries alike.
func workersWithTheSameRandPauseTheSame(t *testing.T) {
	first, second := pausesWithRand(t, 7), pausesWithRand(t, 7)

	if !slices.Equal(first, second) {
		t.Fatalf("same Rand, different pauses:\n %v\n %v", first, second)
	}
	if slices.Equal(first, pausesWithRand(t, 8)) {
		t.Fatal("another seed gave the same pauses")
	}
}

// pausesWithRand runs a worker that retries five unreachable requests, then
// waits five times, and returns the gaps between its requests.
func pausesWithRand(t *testing.T, seed uint64) []time.Duration {
	coord := scripted(slices.Repeat([]coordinator.Assignment{{Kind: coordinator.WaitTask}}, 5)...)
	coord.unreachableRequests = 5
	w := testWorker(coord, memory.NewInput(), memory.NewShuffle(), memory.NewOutput())
	w.WaitInterval = time.Second
	w.Rand = rand.New(rand.NewPCG(seed, 0))

	mustDo(t, w.Run(context.Background()))

	var gaps []time.Duration
	for i := 1; i < len(coord.requestedAt); i++ {
		gaps = append(gaps, coord.requestedAt[i].Sub(coord.requestedAt[i-1]))
	}
	return gaps
}
