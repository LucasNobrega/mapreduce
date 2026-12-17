package worker

import (
	"context"
	"iter"
	"testing"

	"github.com/LucasNobrega/mapreduce"
	"github.com/LucasNobrega/mapreduce/internal/coordinator"
	"github.com/LucasNobrega/mapreduce/memory"
)

func TestWorkerReportsAPanicInMapAsAFailure(t *testing.T) {
	input := memory.NewInput([]mapreduce.KeyValue{{Key: "l0", Value: "a"}})
	coord := scripted(
		coordinator.Assignment{Kind: coordinator.MapTask, Task: 0, Split: "0", NReduce: 1},
		coordinator.Assignment{Kind: coordinator.MapTask, Task: 1, Split: "0", NReduce: 1},
	)
	w := testWorker(coord, input, memory.NewShuffle(), memory.NewOutput())
	w.Job.Map = panickingMap

	mustDo(t, w.Run(context.Background())) // the worker survives the panic and asks for more work

	assertFailedWith(t, coord, "panic: map exploded")
	assertFailedWith(t, coord, "panickingMap") // the stack says where it happened
	if len(coord.failures) != 2 {
		t.Fatalf("failures = %d, want both map tasks reported", len(coord.failures))
	}
}

func TestWorkerReportsAPanicInReduceAsAFailure(t *testing.T) {
	shuffle := memory.NewShuffle()
	loc := commitMapOutput(t, shuffle, 0, []mapreduce.KeyValue{{Key: "a", Value: "1"}})
	output := memory.NewOutput()
	coord := scripted(coordinator.Assignment{Kind: coordinator.ReduceTask, Locations: []string{loc}})
	w := testWorker(coord, memory.NewInput(), shuffle, output)
	w.Job.Reduce = panickingReduce

	mustDo(t, w.Run(context.Background()))

	assertFailedWith(t, coord, "panic: reduce exploded")
	if _, ok := output.Result(0); ok {
		t.Fatal("a reduce that panicked committed its output")
	}
}

func panickingMap(ctx context.Context, key, value string, emit func(key, value string)) error {
	panic("map exploded")
}

func panickingReduce(ctx context.Context, key string, values iter.Seq[string], emit func(value string)) error {
	panic("reduce exploded")
}
