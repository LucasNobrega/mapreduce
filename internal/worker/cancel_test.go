package worker

import (
	"context"
	"errors"
	"iter"
	"testing"

	"github.com/LucasNobrega/mapreduce"
	"github.com/LucasNobrega/mapreduce/internal/coordinator"
	"github.com/LucasNobrega/mapreduce/memory"
)

var threeRecords = []mapreduce.KeyValue{{Key: "l0", Value: "a"}, {Key: "l1", Value: "b"}, {Key: "l2", Value: "c"}}

func TestACancelledMapEndsItsTaskUnreported(t *testing.T) {
	coord := scripted(coordinator.Assignment{Kind: coordinator.MapTask, Split: "0", NReduce: 1})
	w := testWorker(coord, memory.NewInput(threeRecords), memory.NewShuffle(), memory.NewOutput())
	started := make(chan struct{})
	w.Job.Map = mapUntilCancelled(started)

	err := runAndCancelOnce(w, started)

	assertCancelled(t, err)
	assertNothingReported(t, coord)
}

func TestTheWorkerStopsBetweenRecordsOnceCancelled(t *testing.T) {
	coord := scripted(coordinator.Assignment{Kind: coordinator.MapTask, Split: "0", NReduce: 1})
	w := testWorker(coord, memory.NewInput(threeRecords), memory.NewShuffle(), memory.NewOutput())
	ctx, cancel := context.WithCancel(context.Background())
	calls := 0
	w.Job.Map = cancelOnFirstMap(cancel, &calls)

	err := w.Run(ctx)

	assertCancelled(t, err)
	if calls != 1 {
		t.Fatalf("Map called %d times, want 1: the worker should stop between records once ctx is done", calls)
	}
	assertNothingReported(t, coord)
}

func TestACancelledReduceEndsItsTaskUnreported(t *testing.T) {
	shuffle := memory.NewShuffle()
	coord := scripted(reduceOver(t, shuffle, threeRecords))
	w := testWorker(coord, memory.NewInput(), shuffle, memory.NewOutput())
	started := make(chan struct{})
	w.Job.Reduce = reduceUntilCancelled(started)

	err := runAndCancelOnce(w, started)

	assertCancelled(t, err)
	assertNothingReported(t, coord)
}

func TestTheWorkerStopsBetweenKeysOnceCancelled(t *testing.T) {
	shuffle := memory.NewShuffle()
	coord := scripted(reduceOver(t, shuffle, threeRecords))
	output := memory.NewOutput()
	w := testWorker(coord, memory.NewInput(), shuffle, output)
	ctx, cancel := context.WithCancel(context.Background())
	calls := 0
	w.Job.Reduce = cancelOnFirstReduce(cancel, &calls)

	err := w.Run(ctx)

	assertCancelled(t, err)
	if calls != 1 {
		t.Fatalf("Reduce called %d times, want 1: the worker should stop between keys once ctx is done", calls)
	}
	assertNothingReported(t, coord)
	if _, ok := output.Result(0); ok {
		t.Fatal("the cancelled reduce committed its output")
	}
}

type ctxKey struct{}

func TestMapAndReduceGetTheWorkersContext(t *testing.T) {
	shuffle := memory.NewShuffle()
	coord := scripted(
		coordinator.Assignment{Kind: coordinator.MapTask, Split: "0", NReduce: 1},
		reduceOver(t, shuffle, threeRecords),
	)
	w := testWorker(coord, memory.NewInput(threeRecords), shuffle, memory.NewOutput())
	var seen []any
	w.Job.Map = recordMapContext(&seen)
	w.Job.Reduce = recordReduceContext(&seen)
	ctx := context.WithValue(context.Background(), ctxKey{}, "the worker's")

	mustDo(t, w.Run(ctx))

	if len(seen) == 0 {
		t.Fatal("neither Map nor Reduce was called")
	}
	for _, v := range seen {
		if v != "the worker's" {
			t.Fatalf("Map or Reduce saw ctx value %v, want the worker's context", v)
		}
	}
}

// runAndCancelOnce runs w, cancels its context once started is closed, and
// returns what Run returned.
func runAndCancelOnce(w *Worker, started <-chan struct{}) error {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()
	<-started
	cancel()
	return <-done
}

// reduceOver commits records as map task 0's only partition, and returns a
// reduce assignment that reads them.
func reduceOver(t *testing.T, shuffle mapreduce.Shuffle, records []mapreduce.KeyValue) coordinator.Assignment {
	t.Helper()
	location := commitMapOutput(t, shuffle, 0, records)
	return coordinator.Assignment{Kind: coordinator.ReduceTask, Task: 0, Locations: []string{location}}
}

func mapUntilCancelled(started chan<- struct{}) mapreduce.MapFunc {
	return func(ctx context.Context, key, value string, emit func(key, value string)) error {
		close(started)
		<-ctx.Done()
		return ctx.Err()
	}
}

func reduceUntilCancelled(started chan<- struct{}) mapreduce.ReduceFunc {
	return func(ctx context.Context, key string, values iter.Seq[string], emit func(value string)) error {
		close(started)
		<-ctx.Done()
		return ctx.Err()
	}
}

// cancelOnFirstMap returns a Map that ignores ctx, and cancels it on its first call.
func cancelOnFirstMap(cancel context.CancelFunc, calls *int) mapreduce.MapFunc {
	return func(ctx context.Context, key, value string, emit func(key, value string)) error {
		*calls++
		cancel()
		return nil
	}
}

func cancelOnFirstReduce(cancel context.CancelFunc, calls *int) mapreduce.ReduceFunc {
	return func(ctx context.Context, key string, values iter.Seq[string], emit func(value string)) error {
		*calls++
		cancel()
		emit("x")
		return nil
	}
}

func recordMapContext(seen *[]any) mapreduce.MapFunc {
	return func(ctx context.Context, key, value string, emit func(key, value string)) error {
		*seen = append(*seen, ctx.Value(ctxKey{}))
		return nil
	}
}

func recordReduceContext(seen *[]any) mapreduce.ReduceFunc {
	return func(ctx context.Context, key string, values iter.Seq[string], emit func(value string)) error {
		*seen = append(*seen, ctx.Value(ctxKey{}))
		return nil
	}
}

func assertCancelled(t *testing.T, err error) {
	t.Helper()
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Run = %v, want context.Canceled", err)
	}
}

func assertNothingReported(t *testing.T, coord *scriptedCoordinator) {
	t.Helper()
	if len(coord.completions)+len(coord.failures) > 0 {
		t.Fatalf("reported completions %+v and failures %+v, want none", coord.completions, coord.failures)
	}
}
