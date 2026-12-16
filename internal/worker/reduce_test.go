package worker

import (
	"context"
	"testing"

	"github.com/LucasNobrega/mapreduce"
	"github.com/LucasNobrega/mapreduce/internal/coordinator"
	"github.com/LucasNobrega/mapreduce/memory"
)

func TestWorkerReduceMergesEveryLocationInKeyOrder(t *testing.T) {
	shuffle := memory.NewShuffle()
	loc0 := commitMapOutput(t, shuffle, 0, []mapreduce.KeyValue{{Key: "a", Value: "0"}, {Key: "c", Value: "0"}})
	loc1 := commitMapOutput(t, shuffle, 1, []mapreduce.KeyValue{{Key: "a", Value: "1"}, {Key: "b", Value: "1"}, {Key: "c", Value: "1"}})
	output := memory.NewOutput()
	coord := scripted(coordinator.Assignment{Kind: coordinator.ReduceTask, Task: 0, Locations: []string{loc0, loc1}})
	w := testWorker(coord, memory.NewInput(), shuffle, output)
	w.Job.Reduce = joinValues

	mustDo(t, w.Run(context.Background()))

	assertCompletedReduce(t, coord, 0)
	assertResult(t, output, 0, []mapreduce.KeyValue{{Key: "a", Value: "0,1"}, {Key: "b", Value: "1"}, {Key: "c", Value: "0,1"}})
}

func TestWorkerReduceSkipsValuesReduceDidNotRead(t *testing.T) {
	shuffle := memory.NewShuffle()
	loc := commitMapOutput(t, shuffle, 0, []mapreduce.KeyValue{{Key: "a", Value: "1"}, {Key: "a", Value: "2"}, {Key: "a", Value: "3"}, {Key: "b", Value: "4"}})
	output := memory.NewOutput()
	coord := scripted(coordinator.Assignment{Kind: coordinator.ReduceTask, Locations: []string{loc}})
	w := testWorker(coord, memory.NewInput(), shuffle, output)
	w.Job.Reduce = firstValueOnly

	mustDo(t, w.Run(context.Background()))

	assertResult(t, output, 0, []mapreduce.KeyValue{{Key: "a", Value: "1"}, {Key: "b", Value: "4"}})
}

func TestWorkerReportsFailureWhenReduceFails(t *testing.T) {
	shuffle := memory.NewShuffle()
	loc := commitMapOutput(t, shuffle, 0, []mapreduce.KeyValue{{Key: "a", Value: "1"}})
	output := memory.NewOutput()
	coord := scripted(coordinator.Assignment{Kind: coordinator.ReduceTask, Locations: []string{loc}})
	w := testWorker(coord, memory.NewInput(), shuffle, output)
	w.Job.Reduce = failingReduce

	mustDo(t, w.Run(context.Background()))

	assertFailedWith(t, coord, "reduce broke")
	if _, ok := output.Result(0); ok {
		t.Fatal("a failed reduce committed its output")
	}
}

func TestWorkerReportsFailureWhenOutputWriteFails(t *testing.T) {
	shuffle := memory.NewShuffle()
	loc := commitMapOutput(t, shuffle, 0, []mapreduce.KeyValue{{Key: "a", Value: "1"}})
	coord := scripted(coordinator.Assignment{Kind: coordinator.ReduceTask, Locations: []string{loc}})
	w := testWorker(coord, memory.NewInput(), shuffle, brokenOutput{})

	mustDo(t, w.Run(context.Background()))

	assertFailedWith(t, coord, "disk full")
}

func TestWorkerReportsFailureWhenShuffleReadFails(t *testing.T) {
	output := memory.NewOutput()
	coord := scripted(coordinator.Assignment{Kind: coordinator.ReduceTask, Locations: []string{"no-such-location"}})
	w := testWorker(coord, memory.NewInput(), memory.NewShuffle(), output)

	mustDo(t, w.Run(context.Background()))

	assertFailedWith(t, coord, "unknown location")
	if _, ok := output.Result(0); ok {
		t.Fatal("a failed reduce committed its output")
	}
}
