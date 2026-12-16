package worker

import (
	"iter"
	"slices"
	"strings"
	"testing"

	"github.com/LucasNobrega/mapreduce"
	"github.com/LucasNobrega/mapreduce/internal/coordinator"
	"github.com/LucasNobrega/mapreduce/memory"
)

// commitMapOutput commits records, already sorted, as partition 0 of a map task's output.
func commitMapOutput(t *testing.T, s mapreduce.Shuffle, mapTask int, records []mapreduce.KeyValue) string {
	t.Helper()
	w, err := s.Create(mapTask, 0)
	mustDo(t, err)
	for _, kv := range records {
		mustDo(t, w.Write(0, kv))
	}
	location, err := w.Commit()
	mustDo(t, err)
	return location
}

func assertCompletedMap(t *testing.T, coord *scriptedCoordinator, task, attempt int) string {
	t.Helper()
	for _, done := range coord.completions {
		if done.Kind == coordinator.MapTask && done.Task == task && done.Attempt == attempt {
			if done.Location == "" {
				t.Fatalf("map task %d completed without a location", task)
			}
			return done.Location
		}
	}
	t.Fatalf("map task %d attempt %d not completed; completions %+v, failures %+v", task, attempt, coord.completions, coord.failures)
	return ""
}

func assertCompletedReduce(t *testing.T, coord *scriptedCoordinator, task int) {
	t.Helper()
	for _, done := range coord.completions {
		if done.Kind == coordinator.ReduceTask && done.Task == task {
			return
		}
	}
	t.Fatalf("reduce task %d not completed; completions %+v, failures %+v", task, coord.completions, coord.failures)
}

func assertFailedWith(t *testing.T, coord *scriptedCoordinator, message string) {
	t.Helper()
	if len(coord.failures) == 0 {
		t.Fatalf("no coordinator.Failure reported; completions %+v", coord.completions)
	}
	if got := coord.failures[0].Err; !strings.Contains(got, message) {
		t.Fatalf("coordinator.Failure %q, want it to mention %q", got, message)
	}
	for _, done := range coord.completions {
		if done.Kind == coord.failures[0].Kind && done.Task == coord.failures[0].Task {
			t.Fatalf("the failed task was also reported completed: %+v", done)
		}
	}
}

func assertPartition(t *testing.T, s mapreduce.Shuffle, location string, partition int, want []mapreduce.KeyValue) {
	t.Helper()
	got, err := collect(s.Read(location, partition))
	mustDo(t, err)
	assertRecords(t, got, want)
}

func assertResult(t *testing.T, o *memory.Output, reduceTask int, want []mapreduce.KeyValue) {
	t.Helper()
	got, ok := o.Result(reduceTask)
	if !ok {
		t.Fatalf("reduce task %d committed no output", reduceTask)
	}
	assertRecords(t, got, want)
}

// allResults gathers every reduce task's output, sorted by key.
func allResults(t *testing.T, o *memory.Output, nReduce int) []mapreduce.KeyValue {
	t.Helper()
	var all []mapreduce.KeyValue
	for r := range nReduce {
		kvs, ok := o.Result(r)
		if !ok {
			t.Fatalf("reduce task %d committed no output", r)
		}
		all = append(all, kvs...)
	}
	slices.SortFunc(all, keyOrder)
	return all
}

func keyOrder(a, b mapreduce.KeyValue) int { return strings.Compare(a.Key, b.Key) }

// assertDone fails unless the coordinator's job has ended.
func assertDone(t *testing.T, c *coordinator.Coordinator) {
	t.Helper()
	select {
	case <-c.Done():
	default:
		t.Fatal("the job has not ended")
	}
}

// collect drains an iterator, stopping at the first error.
func collect(seq iter.Seq2[mapreduce.KeyValue, error]) ([]mapreduce.KeyValue, error) {
	var kvs []mapreduce.KeyValue
	for kv, err := range seq {
		if err != nil {
			return kvs, err
		}
		kvs = append(kvs, kv)
	}
	return kvs, nil
}

// assertRecords compares records in order. nil and empty are treated as equal.
func assertRecords(t *testing.T, got, want []mapreduce.KeyValue) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Fatalf("records:\n got  %v\n want %v", got, want)
	}
}

func mustDo(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
