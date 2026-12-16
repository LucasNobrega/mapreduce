package worker

import (
	"context"
	"fmt"
	"testing"

	"github.com/LucasNobrega/mapreduce"
	"github.com/LucasNobrega/mapreduce/internal/coordinator"
	"github.com/LucasNobrega/mapreduce/memory"
)

func TestWorkerMapPartitionsAndSortsOutput(t *testing.T) {
	input := memory.NewInput([]mapreduce.KeyValue{{Key: "l0", Value: "b z a"}, {Key: "l1", Value: "y b"}})
	shuffle := memory.NewShuffle()
	coord := scripted(coordinator.Assignment{Kind: coordinator.MapTask, Task: 3, Attempt: 1, Split: "0", NReduce: 2})
	w := testWorker(coord, input, shuffle, memory.NewOutput())
	w.Job.Partition = splitAtM

	mustDo(t, w.Run(context.Background()))

	location := assertCompletedMap(t, coord, 3, 1)
	assertPartition(t, shuffle, location, 0, []mapreduce.KeyValue{{Key: "a", Value: "1"}, {Key: "b", Value: "1"}, {Key: "b", Value: "1"}})
	assertPartition(t, shuffle, location, 1, []mapreduce.KeyValue{{Key: "y", Value: "1"}, {Key: "z", Value: "1"}})
}

func TestWorkerMapKeepsEmitOrderWithinAKey(t *testing.T) {
	input := memory.NewInput([]mapreduce.KeyValue{{Key: "k", Value: "v"}})
	shuffle := memory.NewShuffle()
	coord := scripted(coordinator.Assignment{Kind: coordinator.MapTask, Split: "0", NReduce: 1})
	w := testWorker(coord, input, shuffle, memory.NewOutput())
	w.Job.Map = emitInterleaved

	mustDo(t, w.Run(context.Background()))

	location := assertCompletedMap(t, coord, 0, 0)
	var want []mapreduce.KeyValue
	for _, key := range []string{"a", "b"} {
		for i := range interleavedValues {
			want = append(want, mapreduce.KeyValue{Key: key, Value: fmt.Sprint(i)})
		}
	}
	assertPartition(t, shuffle, location, 0, want)
}

func TestWorkerMapDefaultsToHashPartitioning(t *testing.T) {
	words := "alpha beta gamma delta epsilon zeta eta theta"
	input := memory.NewInput([]mapreduce.KeyValue{{Key: "l0", Value: words}})
	shuffle := memory.NewShuffle()
	coord := scripted(coordinator.Assignment{Kind: coordinator.MapTask, Split: "0", NReduce: 3})
	w := testWorker(coord, input, shuffle, memory.NewOutput()) // Job.Partition is nil

	mustDo(t, w.Run(context.Background()))

	location := assertCompletedMap(t, coord, 0, 0)
	for p := range 3 {
		records, err := collect(shuffle.Read(location, p))
		mustDo(t, err)
		for _, kv := range records {
			if want := fnvPartition(kv.Key, 3); p != want {
				t.Errorf("key %q in partition %d, want %d (FNV-1a)", kv.Key, p, want)
			}
		}
	}
}

func TestWorkerMapFailsOnPartitionOutOfRange(t *testing.T) {
	input := memory.NewInput([]mapreduce.KeyValue{{Key: "l0", Value: "a"}})
	coord := scripted(coordinator.Assignment{Kind: coordinator.MapTask, Split: "0", NReduce: 2})
	w := testWorker(coord, input, memory.NewShuffle(), memory.NewOutput())
	w.Job.Partition = alwaysPartitionTwo

	mustDo(t, w.Run(context.Background()))

	assertFailedWith(t, coord, "partition")
}

func TestWorkerReportsFailureWhenMapFails(t *testing.T) {
	input := memory.NewInput([]mapreduce.KeyValue{{Key: "l0", Value: "a"}})
	coord := scripted(coordinator.Assignment{Kind: coordinator.MapTask, Task: 2, Attempt: 5, Split: "0", NReduce: 1})
	w := testWorker(coord, input, memory.NewShuffle(), memory.NewOutput())
	w.Job.Map = failingMap

	mustDo(t, w.Run(context.Background()))

	assertFailedWith(t, coord, "bad record")
	if got := coord.failures[0]; got.Kind != coordinator.MapTask || got.Task != 2 || got.Attempt != 5 {
		t.Fatalf("coordinator.Failure = %+v, want map task 2 attempt 5", got)
	}
}

func TestWorkerReportsFailureWhenInputFails(t *testing.T) {
	coord := scripted(coordinator.Assignment{Kind: coordinator.MapTask, Split: "no-such-split", NReduce: 1})
	w := testWorker(coord, memory.NewInput(), memory.NewShuffle(), memory.NewOutput())

	mustDo(t, w.Run(context.Background()))

	assertFailedWith(t, coord, "unknown split")
}

func TestWorkerKeepsWorkingAfterAFailure(t *testing.T) {
	input := memory.NewInput([]mapreduce.KeyValue{{Key: "l0", Value: "a"}})
	coord := scripted(
		coordinator.Assignment{Kind: coordinator.MapTask, Task: 0, Split: "no-such-split", NReduce: 1},
		coordinator.Assignment{Kind: coordinator.MapTask, Task: 1, Split: "0", NReduce: 1},
	)
	w := testWorker(coord, input, memory.NewShuffle(), memory.NewOutput())

	mustDo(t, w.Run(context.Background()))

	assertFailedWith(t, coord, "unknown split")
	assertCompletedMap(t, coord, 1, 0)
}
