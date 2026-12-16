package mapreduce

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"iter"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

// ---- Map tasks ----

func TestWorkerMapPartitionsAndSortsOutput(t *testing.T) {
	input := NewMemoryInput([]KeyValue{{"l0", "b z a"}, {"l1", "y b"}})
	shuffle := NewMemoryShuffle()
	coord := scripted(assignment{Kind: mapTask, Task: 3, Attempt: 1, Split: "0", NReduce: 2})
	w := testWorker(coord, input, shuffle, NewMemoryOutput())
	w.job.Partition = splitAtM

	mustDo(t, w.run(context.Background()))

	location := assertCompletedMap(t, coord, 3, 1)
	assertPartition(t, shuffle, location, 0, []KeyValue{{"a", "1"}, {"b", "1"}, {"b", "1"}})
	assertPartition(t, shuffle, location, 1, []KeyValue{{"y", "1"}, {"z", "1"}})
}

func TestWorkerMapKeepsEmitOrderWithinAKey(t *testing.T) {
	input := NewMemoryInput([]KeyValue{{"k", "v"}})
	shuffle := NewMemoryShuffle()
	coord := scripted(assignment{Kind: mapTask, Split: "0", NReduce: 1})
	w := testWorker(coord, input, shuffle, NewMemoryOutput())
	w.job.Map = emitInterleaved

	mustDo(t, w.run(context.Background()))

	location := assertCompletedMap(t, coord, 0, 0)
	var want []KeyValue
	for _, key := range []string{"a", "b"} {
		for i := range interleavedValues {
			want = append(want, KeyValue{key, fmt.Sprint(i)})
		}
	}
	assertPartition(t, shuffle, location, 0, want)
}

func TestWorkerMapDefaultsToHashPartitioning(t *testing.T) {
	words := "alpha beta gamma delta epsilon zeta eta theta"
	input := NewMemoryInput([]KeyValue{{"l0", words}})
	shuffle := NewMemoryShuffle()
	coord := scripted(assignment{Kind: mapTask, Split: "0", NReduce: 3})
	w := testWorker(coord, input, shuffle, NewMemoryOutput()) // Job.Partition is nil

	mustDo(t, w.run(context.Background()))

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
	input := NewMemoryInput([]KeyValue{{"l0", "a"}})
	coord := scripted(assignment{Kind: mapTask, Split: "0", NReduce: 2})
	w := testWorker(coord, input, NewMemoryShuffle(), NewMemoryOutput())
	w.job.Partition = alwaysPartitionTwo

	mustDo(t, w.run(context.Background()))

	assertFailedWith(t, coord, "partition")
}

func TestWorkerReportsFailureWhenMapFails(t *testing.T) {
	input := NewMemoryInput([]KeyValue{{"l0", "a"}})
	coord := scripted(assignment{Kind: mapTask, Task: 2, Attempt: 5, Split: "0", NReduce: 1})
	w := testWorker(coord, input, NewMemoryShuffle(), NewMemoryOutput())
	w.job.Map = failingMap

	mustDo(t, w.run(context.Background()))

	assertFailedWith(t, coord, "bad record")
	if got := coord.failures[0]; got.Kind != mapTask || got.Task != 2 || got.Attempt != 5 {
		t.Fatalf("failure = %+v, want map task 2 attempt 5", got)
	}
}

func TestWorkerReportsFailureWhenInputFails(t *testing.T) {
	coord := scripted(assignment{Kind: mapTask, Split: "no-such-split", NReduce: 1})
	w := testWorker(coord, NewMemoryInput(), NewMemoryShuffle(), NewMemoryOutput())

	mustDo(t, w.run(context.Background()))

	assertFailedWith(t, coord, "unknown split")
}

func TestWorkerKeepsWorkingAfterAFailure(t *testing.T) {
	input := NewMemoryInput([]KeyValue{{"l0", "a"}})
	coord := scripted(
		assignment{Kind: mapTask, Task: 0, Split: "no-such-split", NReduce: 1},
		assignment{Kind: mapTask, Task: 1, Split: "0", NReduce: 1},
	)
	w := testWorker(coord, input, NewMemoryShuffle(), NewMemoryOutput())

	mustDo(t, w.run(context.Background()))

	assertFailedWith(t, coord, "unknown split")
	assertCompletedMap(t, coord, 1, 0)
}

// ---- Reduce tasks ----

func TestWorkerReduceMergesEveryLocationInKeyOrder(t *testing.T) {
	shuffle := NewMemoryShuffle()
	loc0 := commitMapOutput(t, shuffle, 0, []KeyValue{{"a", "0"}, {"c", "0"}})
	loc1 := commitMapOutput(t, shuffle, 1, []KeyValue{{"a", "1"}, {"b", "1"}, {"c", "1"}})
	output := NewMemoryOutput()
	coord := scripted(assignment{Kind: reduceTask, Task: 0, Locations: []string{loc0, loc1}})
	w := testWorker(coord, NewMemoryInput(), shuffle, output)
	w.job.Reduce = joinValues

	mustDo(t, w.run(context.Background()))

	assertCompletedReduce(t, coord, 0)
	assertResult(t, output, 0, []KeyValue{{"a", "0,1"}, {"b", "1"}, {"c", "0,1"}})
}

func TestWorkerReduceSkipsValuesReduceDidNotRead(t *testing.T) {
	shuffle := NewMemoryShuffle()
	loc := commitMapOutput(t, shuffle, 0, []KeyValue{{"a", "1"}, {"a", "2"}, {"a", "3"}, {"b", "4"}})
	output := NewMemoryOutput()
	coord := scripted(assignment{Kind: reduceTask, Locations: []string{loc}})
	w := testWorker(coord, NewMemoryInput(), shuffle, output)
	w.job.Reduce = firstValueOnly

	mustDo(t, w.run(context.Background()))

	assertResult(t, output, 0, []KeyValue{{"a", "1"}, {"b", "4"}})
}

func TestWorkerReportsFailureWhenReduceFails(t *testing.T) {
	shuffle := NewMemoryShuffle()
	loc := commitMapOutput(t, shuffle, 0, []KeyValue{{"a", "1"}})
	output := NewMemoryOutput()
	coord := scripted(assignment{Kind: reduceTask, Locations: []string{loc}})
	w := testWorker(coord, NewMemoryInput(), shuffle, output)
	w.job.Reduce = failingReduce

	mustDo(t, w.run(context.Background()))

	assertFailedWith(t, coord, "reduce broke")
	if _, ok := output.Result(0); ok {
		t.Fatal("a failed reduce committed its output")
	}
}

func TestWorkerReportsFailureWhenOutputWriteFails(t *testing.T) {
	shuffle := NewMemoryShuffle()
	loc := commitMapOutput(t, shuffle, 0, []KeyValue{{"a", "1"}})
	coord := scripted(assignment{Kind: reduceTask, Locations: []string{loc}})
	w := testWorker(coord, NewMemoryInput(), shuffle, brokenOutput{})

	mustDo(t, w.run(context.Background()))

	assertFailedWith(t, coord, "disk full")
}

func TestWorkerReportsFailureWhenShuffleReadFails(t *testing.T) {
	output := NewMemoryOutput()
	coord := scripted(assignment{Kind: reduceTask, Locations: []string{"no-such-location"}})
	w := testWorker(coord, NewMemoryInput(), NewMemoryShuffle(), output)

	mustDo(t, w.run(context.Background()))

	assertFailedWith(t, coord, "unknown location")
	if _, ok := output.Result(0); ok {
		t.Fatal("a failed reduce committed its output")
	}
}

// ---- Waiting, exiting, errors ----

func TestWorkerWaitsAnIntervalPlusJitter(t *testing.T) {
	synctest.Test(t, workerWaitsAnIntervalPlusJitter)
}

func workerWaitsAnIntervalPlusJitter(t *testing.T) {
	coord := scripted(slices.Repeat([]assignment{{Kind: waitTask}}, 10)...)
	w := testWorker(coord, NewMemoryInput(), NewMemoryShuffle(), NewMemoryOutput())
	w.waitInterval = time.Second

	mustDo(t, w.run(context.Background()))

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
	coord.whenEmpty = assignment{Kind: waitTask} // wait forever
	w := testWorker(coord, NewMemoryInput(), NewMemoryShuffle(), NewMemoryOutput())
	w.waitInterval = time.Second
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	if err := w.run(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("run = %v, want context.DeadlineExceeded", err)
	}
}

func TestWorkerReturnsWhenCoordinatorIsUnreachable(t *testing.T) {
	unreachable := errors.New("connection refused")
	coord := scripted()
	coord.requestErr = unreachable
	w := testWorker(coord, NewMemoryInput(), NewMemoryShuffle(), NewMemoryOutput())

	if err := w.run(context.Background()); !errors.Is(err, unreachable) {
		t.Fatalf("run = %v, want %v", err, unreachable)
	}
}

func TestWorkerReturnsWhenAReportCannotBeDelivered(t *testing.T) {
	unreachable := errors.New("connection refused")
	input := NewMemoryInput([]KeyValue{{"l0", "a"}})
	coord := scripted(assignment{Kind: mapTask, Split: "0", NReduce: 1}, assignment{Kind: mapTask, Split: "0", NReduce: 1})
	coord.reportErr = unreachable
	w := testWorker(coord, input, NewMemoryShuffle(), NewMemoryOutput())

	if err := w.run(context.Background()); !errors.Is(err, unreachable) {
		t.Fatalf("run = %v, want %v", err, unreachable)
	}
	if len(coord.requestedAt) != 1 {
		t.Fatalf("asked for %d tasks after a lost report, want to stop after 1", len(coord.requestedAt))
	}
}

// ---- Against the real coordinator ----

func TestWorkersRunAJobThroughTheCoordinator(t *testing.T) {
	input := NewMemoryInput(
		[]KeyValue{{"l0", "the cat"}, {"l1", "the dog"}},
		[]KeyValue{{"l0", "a cat"}},
	)
	splits, err := input.Splits()
	mustDo(t, err)
	c, err := newCoordinator(splits, 2, coordinatorOptions{TaskTimeout: time.Minute})
	mustDo(t, err)
	shuffle, output := NewMemoryShuffle(), NewMemoryOutput()

	var wg sync.WaitGroup
	errs := make([]error, 3)
	for i := range errs {
		w := testWorker(localClient{c}, input, shuffle, output)
		wg.Go(func() { errs[i] = w.run(context.Background()) })
	}
	wg.Wait()

	for _, err := range errs {
		mustDo(t, err)
	}
	assertDone(t, c)
	mustDo(t, c.err())
	assertRecords(t, allResults(t, output, 2), []KeyValue{{"a", "1"}, {"cat", "2"}, {"dog", "1"}, {"the", "2"}})
}

// ---- Fake coordinator ----

// scriptedCoordinator hands out a fixed list of assignments, then whenEmpty
// (exit, unless set), and records every report.
type scriptedCoordinator struct {
	script      []assignment
	whenEmpty   assignment
	requestErr  error // returned instead of an assignment once the script runs out
	reportErr   error // returned from every report
	requestedAt []time.Time
	completions []completion
	failures    []failure
}

func scripted(script ...assignment) *scriptedCoordinator {
	return &scriptedCoordinator{script: script, whenEmpty: assignment{Kind: exitTask}}
}

// maxRequests stops a worker that loops without waiting, so such a bug fails
// the test instead of growing requestedAt until the machine runs out of memory.
const maxRequests = 1000

func (s *scriptedCoordinator) requestTask(ctx context.Context) (assignment, error) {
	if len(s.requestedAt) >= maxRequests {
		return assignment{}, errors.New("scripted coordinator: too many requests, is the worker waiting?")
	}
	s.requestedAt = append(s.requestedAt, time.Now())
	if len(s.script) > 0 {
		next := s.script[0]
		s.script = s.script[1:]
		return next, nil
	}
	if s.requestErr != nil {
		return assignment{}, s.requestErr
	}
	return s.whenEmpty, nil
}

func (s *scriptedCoordinator) reportCompletion(ctx context.Context, done completion) error {
	s.completions = append(s.completions, done)
	return s.reportErr
}

func (s *scriptedCoordinator) reportFailure(ctx context.Context, f failure) error {
	s.failures = append(s.failures, f)
	return s.reportErr
}

// brokenOutput is an Output whose writers fail on every write.
type brokenOutput struct{}

func (brokenOutput) Create(reduceTask, attempt int) (OutputWriter, error) { return brokenWriter{}, nil }

type brokenWriter struct{}

func (brokenWriter) Write(kv KeyValue) error { return errors.New("disk full") }
func (brokenWriter) Commit() error           { return nil } // the lost writes must still fail the task
func (brokenWriter) Abort() error            { return nil }

// ---- Jobs used by the tests ----

// testWorker builds a worker running word count: Map emits (word, "1"),
// Reduce emits the number of values.
func testWorker(coord coordinatorClient, input Input, shuffle Shuffle, output Output) *worker {
	return &worker{
		coordinator:  coord,
		job:          Job{Map: countWords, Reduce: countValues},
		input:        input,
		shuffle:      shuffle,
		output:       output,
		waitInterval: time.Millisecond,
	}
}

func countWords(key, value string, emit func(key, value string)) error {
	for word := range strings.FieldsSeq(value) {
		emit(word, "1")
	}
	return nil
}

func countValues(key string, values iter.Seq[string], emit func(value string)) error {
	n := 0
	for range values {
		n++
	}
	emit(fmt.Sprint(n))
	return nil
}

func joinValues(key string, values iter.Seq[string], emit func(value string)) error {
	emit(strings.Join(slices.Collect(values), ","))
	return nil
}

func firstValueOnly(key string, values iter.Seq[string], emit func(value string)) error {
	for v := range values {
		emit(v)
		break
	}
	return nil
}

// interleavedValues is above 12, where Go's sort stops using insertion sort,
// which happens to be stable: an unstable sort would reorder the values.
const interleavedValues = 20

// emitInterleaved emits b0 a0 b1 a1 ..., so sorting by key must keep each key's values in order.
func emitInterleaved(key, value string, emit func(key, value string)) error {
	for i := range interleavedValues {
		emit("b", fmt.Sprint(i))
		emit("a", fmt.Sprint(i))
	}
	return nil
}

func failingMap(key, value string, emit func(key, value string)) error {
	return errors.New("bad record")
}

func failingReduce(key string, values iter.Seq[string], emit func(value string)) error {
	return errors.New("reduce broke")
}

// splitAtM sends keys before "m" to partition 0, the rest to partition 1.
func splitAtM(key string, nReduce int) int {
	if key < "m" {
		return 0
	}
	return 1
}

func alwaysPartitionTwo(key string, nReduce int) int { return 2 }

func fnvPartition(key string, nReduce int) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() % uint32(nReduce))
}

// ---- Helpers ----

// commitMapOutput commits records, already sorted, as partition 0 of a map task's output.
func commitMapOutput(t *testing.T, s Shuffle, mapTask int, records []KeyValue) string {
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
		if done.Kind == mapTask && done.Task == task && done.Attempt == attempt {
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
		if done.Kind == reduceTask && done.Task == task {
			return
		}
	}
	t.Fatalf("reduce task %d not completed; completions %+v, failures %+v", task, coord.completions, coord.failures)
}

func assertFailedWith(t *testing.T, coord *scriptedCoordinator, message string) {
	t.Helper()
	if len(coord.failures) == 0 {
		t.Fatalf("no failure reported; completions %+v", coord.completions)
	}
	if got := coord.failures[0].Err; !strings.Contains(got, message) {
		t.Fatalf("failure %q, want it to mention %q", got, message)
	}
	for _, done := range coord.completions {
		if done.Kind == coord.failures[0].Kind && done.Task == coord.failures[0].Task {
			t.Fatalf("the failed task was also reported completed: %+v", done)
		}
	}
}

func assertPartition(t *testing.T, s Shuffle, location string, partition int, want []KeyValue) {
	t.Helper()
	got, err := collect(s.Read(location, partition))
	mustDo(t, err)
	assertRecords(t, got, want)
}

func assertResult(t *testing.T, o *MemoryOutput, reduceTask int, want []KeyValue) {
	t.Helper()
	got, ok := o.Result(reduceTask)
	if !ok {
		t.Fatalf("reduce task %d committed no output", reduceTask)
	}
	assertRecords(t, got, want)
}

// allResults gathers every reduce task's output, sorted by key.
func allResults(t *testing.T, o *MemoryOutput, nReduce int) []KeyValue {
	t.Helper()
	var all []KeyValue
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

func keyOrder(a, b KeyValue) int { return strings.Compare(a.Key, b.Key) }
