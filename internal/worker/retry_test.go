package worker

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/LucasNobrega/mapreduce"
	"github.com/LucasNobrega/mapreduce/internal/coordinator"
	"github.com/LucasNobrega/mapreduce/memory"
)

func TestWorkerAsksAgainWhileTheCoordinatorIsUnreachable(t *testing.T) {
	synctest.Test(t, workerAsksAgainWhileTheCoordinatorIsUnreachable)
}

func workerAsksAgainWhileTheCoordinatorIsUnreachable(t *testing.T) {
	coord := scripted() // then exit
	coord.unreachableRequests = 3
	w := testWorker(coord, memory.NewInput(), memory.NewShuffle(), memory.NewOutput())

	mustDo(t, w.Run(context.Background()))

	if len(coord.requestedAt) != 4 {
		t.Fatalf("asked %d times, want 3 unreachable tries and 1 that got through", len(coord.requestedAt))
	}
}

func TestWorkerSendsAReportAgainWhileTheCoordinatorIsUnreachable(t *testing.T) {
	synctest.Test(t, workerSendsAReportAgainWhileTheCoordinatorIsUnreachable)
}

func workerSendsAReportAgainWhileTheCoordinatorIsUnreachable(t *testing.T) {
	input := memory.NewInput([]mapreduce.KeyValue{{Key: "l0", Value: "a"}})
	coord := scripted(coordinator.Assignment{Kind: coordinator.MapTask, Split: "0", NReduce: 1})
	coord.unreachableReports = 2
	w := testWorker(coord, input, memory.NewShuffle(), memory.NewOutput())

	mustDo(t, w.Run(context.Background()))

	if len(coord.completions) != 3 {
		t.Fatalf("sent the completion %d times, want 2 lost and 1 delivered", len(coord.completions))
	}
	if coord.completions[0] != coord.completions[2] {
		t.Fatalf("the report changed between tries: %+v, then %+v", coord.completions[0], coord.completions[2])
	}
}

func TestWorkerGivesUpOnAnUnreachableCoordinatorAfterRetryFor(t *testing.T) {
	synctest.Test(t, workerGivesUpOnAnUnreachableCoordinatorAfterRetryFor)
}

func workerGivesUpOnAnUnreachableCoordinatorAfterRetryFor(t *testing.T) {
	coord := scripted()
	coord.unreachableRequests = maxRequests
	w := testWorker(coord, memory.NewInput(), memory.NewShuffle(), memory.NewOutput())
	w.RetryFor = 10 * time.Second
	start := time.Now()

	err := w.Run(context.Background())

	if !errors.Is(err, ErrUnreachable) {
		t.Fatalf("run = %v, want ErrUnreachable", err)
	}
	if took := time.Since(start); took < 10*time.Second || took > 12*time.Second {
		t.Fatalf("gave up after %v, want just after 10s", took)
	}
}

func TestWorkerRetriesWithGrowingWaits(t *testing.T) {
	synctest.Test(t, workerRetriesWithGrowingWaits)
}

func workerRetriesWithGrowingWaits(t *testing.T) {
	coord := scripted()
	coord.unreachableRequests = maxRequests
	w := testWorker(coord, memory.NewInput(), memory.NewShuffle(), memory.NewOutput())
	w.RetryFor = 10 * time.Second

	if err := w.Run(context.Background()); !errors.Is(err, ErrUnreachable) {
		t.Fatalf("run = %v, want ErrUnreachable", err)
	}

	// From 50ms, doubling up to 1s, each with up to 50% jitter.
	if first := coord.requestedAt[1].Sub(coord.requestedAt[0]); first < 50*time.Millisecond || first > 75*time.Millisecond {
		t.Fatalf("first retry after %v, want 50ms to 75ms", first)
	}
	for i := 1; i < len(coord.requestedAt); i++ {
		if gap := coord.requestedAt[i].Sub(coord.requestedAt[i-1]); gap > 1500*time.Millisecond {
			t.Fatalf("waited %v between tries, want at most 1.5s", gap)
		}
	}
	if len(coord.requestedAt) > 25 {
		t.Fatalf("tried %d times in 10s: not backing off", len(coord.requestedAt))
	}
}

// RetryFor is a budget for one call, not for the worker's whole life.
func TestWorkerGivesEachCallItsOwnRetryFor(t *testing.T) {
	synctest.Test(t, workerGivesEachCallItsOwnRetryFor)
}

func workerGivesEachCallItsOwnRetryFor(t *testing.T) {
	input := memory.NewInput([]mapreduce.KeyValue{{Key: "l0", Value: "a"}})
	coord := scripted(coordinator.Assignment{Kind: coordinator.MapTask, Split: "0", NReduce: 1})
	coord.unreachableRequests = 9 // about 5.5s to 8.3s of retries
	coord.unreachableReports = 9  // and as much again
	w := testWorker(coord, input, memory.NewShuffle(), memory.NewOutput())
	w.RetryFor = 10 * time.Second
	start := time.Now()

	mustDo(t, w.Run(context.Background()))

	if took := time.Since(start); took <= 10*time.Second {
		t.Fatalf("the whole run took %v; the test needs more than RetryFor in total", took)
	}
}

func TestWorkerStopsRetryingWhenContextIsCancelled(t *testing.T) {
	synctest.Test(t, workerStopsRetryingWhenContextIsCancelled)
}

func workerStopsRetryingWhenContextIsCancelled(t *testing.T) {
	coord := scripted()
	coord.unreachableRequests = maxRequests
	w := testWorker(coord, memory.NewInput(), memory.NewShuffle(), memory.NewOutput())
	w.RetryFor = time.Hour
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	if err := w.Run(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("run = %v, want context.DeadlineExceeded", err)
	}
}
