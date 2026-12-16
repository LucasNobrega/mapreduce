package mapreduce

import (
	"fmt"
	"iter"
	"slices"
	"sync"
	"testing"
)

// Contract tests: the behaviour every implementation of an interface must have.
// Each implementation's own test file calls the matching test...Contract function.

// ---- Shuffle contract ----

// testShuffleContract checks a Shuffle implementation. newShuffle must return a
// fresh, empty shuffle on every call.
func testShuffleContract(t *testing.T, newShuffle func(t *testing.T) Shuffle) {
	cases := []struct {
		name string
		test func(t *testing.T, s Shuffle)
	}{
		{"ReadReturnsCommittedRecordsInOrder", shuffleReadReturnsCommittedRecordsInOrder},
		{"PartitionsDoNotMix", shufflePartitionsDoNotMix},
		{"EmptyPartitionReadsAsEmpty", shuffleEmptyPartitionReadsAsEmpty},
		{"UnknownLocationIsAnError", shuffleUnknownLocationIsAnError},
		{"EachAttemptGetsItsOwnLocation", shuffleEachAttemptGetsItsOwnLocation},
		{"EachMapTaskGetsItsOwnLocation", shuffleEachMapTaskGetsItsOwnLocation},
		{"WriteAfterCommitFails", shuffleWriteAfterCommitFails},
		{"CommitAfterAbortFails", shuffleCommitAfterAbortFails},
		{"ReaderCanStopEarly", shuffleReaderCanStopEarly},
		{"ConcurrentWritersDoNotInterfere", shuffleConcurrentWritersDoNotInterfere},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) { c.test(t, newShuffle(t)) })
	}
}

func shuffleReadReturnsCommittedRecordsInOrder(t *testing.T, s Shuffle) {
	// Duplicate keys and unsorted order: the shuffle must neither sort nor merge.
	want := []KeyValue{{"pear", "1"}, {"apple", "2"}, {"pear", "3"}}

	loc := writeShuffle(t, s, 0, 0, map[int][]KeyValue{0: want})

	assertRecords(t, readShuffle(t, s, loc, 0), want)
}

func shufflePartitionsDoNotMix(t *testing.T, s Shuffle) {
	w := createShuffleWriter(t, s, 0, 0)
	// Interleave writes across partitions.
	mustDo(t, w.Write(0, KeyValue{"a", "1"}))
	mustDo(t, w.Write(1, KeyValue{"b", "2"}))
	mustDo(t, w.Write(0, KeyValue{"c", "3"}))
	mustDo(t, w.Write(2, KeyValue{"d", "4"}))
	loc := commitShuffle(t, w)

	assertRecords(t, readShuffle(t, s, loc, 0), []KeyValue{{"a", "1"}, {"c", "3"}})
	assertRecords(t, readShuffle(t, s, loc, 1), []KeyValue{{"b", "2"}})
	assertRecords(t, readShuffle(t, s, loc, 2), []KeyValue{{"d", "4"}})
}

func shuffleEmptyPartitionReadsAsEmpty(t *testing.T, s Shuffle) {
	loc := writeShuffle(t, s, 0, 0, map[int][]KeyValue{0: {{"a", "1"}}})

	assertRecords(t, readShuffle(t, s, loc, 7), nil)
}

func shuffleUnknownLocationIsAnError(t *testing.T, s Shuffle) {
	if _, err := collect(s.Read("no-such-location", 0)); err == nil {
		t.Fatal("reading an unknown location: got no error")
	}
}

func shuffleEachAttemptGetsItsOwnLocation(t *testing.T, s Shuffle) {
	first := []KeyValue{{"a", "from attempt 0"}}
	second := []KeyValue{{"a", "from attempt 1"}}

	loc0 := writeShuffle(t, s, 3, 0, map[int][]KeyValue{0: first})
	loc1 := writeShuffle(t, s, 3, 1, map[int][]KeyValue{0: second})

	if loc0 == loc1 {
		t.Fatalf("two attempts of the same map task share location %q", loc0)
	}
	assertRecords(t, readShuffle(t, s, loc0, 0), first)
	assertRecords(t, readShuffle(t, s, loc1, 0), second)
}

func shuffleEachMapTaskGetsItsOwnLocation(t *testing.T, s Shuffle) {
	loc0 := writeShuffle(t, s, 0, 0, map[int][]KeyValue{0: {{"a", "map 0"}}})
	loc1 := writeShuffle(t, s, 1, 0, map[int][]KeyValue{0: {{"a", "map 1"}}})

	if loc0 == loc1 {
		t.Fatalf("two map tasks share location %q", loc0)
	}
	assertRecords(t, readShuffle(t, s, loc0, 0), []KeyValue{{"a", "map 0"}})
	assertRecords(t, readShuffle(t, s, loc1, 0), []KeyValue{{"a", "map 1"}})
}

func shuffleWriteAfterCommitFails(t *testing.T, s Shuffle) {
	w := createShuffleWriter(t, s, 0, 0)
	commitShuffle(t, w)

	if err := w.Write(0, KeyValue{"late", "1"}); err == nil {
		t.Fatal("Write after Commit: got no error")
	}
}

func shuffleCommitAfterAbortFails(t *testing.T, s Shuffle) {
	w := createShuffleWriter(t, s, 0, 0)
	mustDo(t, w.Write(0, KeyValue{"a", "1"}))
	mustDo(t, w.Abort())

	if _, err := w.Commit(); err == nil {
		t.Fatal("Commit after Abort: got no error")
	}
}

func shuffleReaderCanStopEarly(t *testing.T, s Shuffle) {
	all := []KeyValue{{"a", "1"}, {"b", "2"}, {"c", "3"}}
	loc := writeShuffle(t, s, 0, 0, map[int][]KeyValue{0: all})

	// An iterator that ignores the stop signal makes this loop panic.
	for _, err := range s.Read(loc, 0) {
		mustDo(t, err)
		break
	}

	// Stopping early must not consume or damage the data.
	assertRecords(t, readShuffle(t, s, loc, 0), all)
}

func shuffleConcurrentWritersDoNotInterfere(t *testing.T, s Shuffle) {
	const mapTasks, partitions, perPartition = 8, 4, 50

	locations := make([]string, mapTasks)
	errs := make([]error, mapTasks)
	var wg sync.WaitGroup
	for m := range mapTasks {
		wg.Go(func() { locations[m], errs[m] = writeNumbered(s, m, partitions, perPartition) })
	}
	wg.Wait()

	for m := range mapTasks {
		mustDo(t, errs[m])
		for p := range partitions {
			assertRecords(t, readShuffle(t, s, locations[m], p), numbered(m, p, perPartition))
		}
	}
}

// writeNumbered writes perPartition numbered records to each partition of map task m.
// It returns an error instead of failing the test, because it runs in a goroutine.
func writeNumbered(s Shuffle, m, partitions, perPartition int) (string, error) {
	w, err := s.Create(m, 0)
	if err != nil {
		return "", err
	}
	for p := range partitions {
		for _, kv := range numbered(m, p, perPartition) {
			if err := w.Write(p, kv); err != nil {
				return "", err
			}
		}
	}
	return w.Commit()
}

// numbered returns n records that identify their map task, partition and position.
func numbered(m, p, n int) []KeyValue {
	kvs := make([]KeyValue, n)
	for i := range kvs {
		kvs[i] = KeyValue{Key: fmt.Sprintf("m%d-p%d", m, p), Value: fmt.Sprint(i)}
	}
	return kvs
}

// ---- Output contract ----

// outputUnderTest pairs an Output with a way to see what it committed, which is
// implementation specific and so not part of the Output interface.
type outputUnderTest struct {
	output Output
	// result returns the committed records of a reduce task, and false if
	// nothing was committed for it.
	result func(reduceTask int) ([]KeyValue, bool)
}

// testOutputContract checks an Output implementation. newOutput must return a
// fresh, empty output on every call.
func testOutputContract(t *testing.T, newOutput func(t *testing.T) outputUnderTest) {
	cases := []struct {
		name string
		test func(t *testing.T, o outputUnderTest)
	}{
		{"CommittedRecordsAreVisibleInOrder", outputCommittedRecordsAreVisibleInOrder},
		{"UncommittedRecordsAreInvisible", outputUncommittedRecordsAreInvisible},
		{"AbortedRecordsAreInvisible", outputAbortedRecordsAreInvisible},
		{"EmptyCommitIsVisibleAsEmpty", outputEmptyCommitIsVisibleAsEmpty},
		{"ReduceTasksDoNotMix", outputReduceTasksDoNotMix},
		{"TwoCommittedAttemptsLeaveOneCopy", outputTwoCommittedAttemptsLeaveOneCopy},
		{"WriteAfterCommitFails", outputWriteAfterCommitFails},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) { c.test(t, newOutput(t)) })
	}
}

func outputCommittedRecordsAreVisibleInOrder(t *testing.T, o outputUnderTest) {
	want := []KeyValue{{"pear", "1"}, {"apple", "2"}}

	writeOutput(t, o.output, 0, 0, want)

	assertCommitted(t, o, 0, want)
}

func outputUncommittedRecordsAreInvisible(t *testing.T, o outputUnderTest) {
	w := createOutputWriter(t, o.output, 0, 0)
	mustDo(t, w.Write(KeyValue{"a", "1"}))

	assertNotCommitted(t, o, 0)
}

func outputAbortedRecordsAreInvisible(t *testing.T, o outputUnderTest) {
	w := createOutputWriter(t, o.output, 0, 0)
	mustDo(t, w.Write(KeyValue{"a", "1"}))
	mustDo(t, w.Abort())

	assertNotCommitted(t, o, 0)
}

func outputEmptyCommitIsVisibleAsEmpty(t *testing.T, o outputUnderTest) {
	writeOutput(t, o.output, 0, 0, nil)

	assertCommitted(t, o, 0, nil)
}

func outputReduceTasksDoNotMix(t *testing.T, o outputUnderTest) {
	writeOutput(t, o.output, 0, 0, []KeyValue{{"a", "reduce 0"}})
	writeOutput(t, o.output, 1, 0, []KeyValue{{"a", "reduce 1"}})

	assertCommitted(t, o, 0, []KeyValue{{"a", "reduce 0"}})
	assertCommitted(t, o, 1, []KeyValue{{"a", "reduce 1"}})
}

func outputTwoCommittedAttemptsLeaveOneCopy(t *testing.T, o outputUnderTest) {
	// Reduce is deterministic, so both attempts produce the same records.
	records := []KeyValue{{"a", "1"}, {"b", "2"}}

	writeOutput(t, o.output, 0, 0, records)
	writeOutput(t, o.output, 0, 1, records)

	assertCommitted(t, o, 0, records) // once, not appended twice
}

func outputWriteAfterCommitFails(t *testing.T, o outputUnderTest) {
	w := createOutputWriter(t, o.output, 0, 0)
	mustDo(t, w.Commit())

	if err := w.Write(KeyValue{"late", "1"}); err == nil {
		t.Fatal("Write after Commit: got no error")
	}
}

// ---- Helpers ----

func createShuffleWriter(t *testing.T, s Shuffle, mapTask, attempt int) ShuffleWriter {
	t.Helper()
	w, err := s.Create(mapTask, attempt)
	mustDo(t, err)
	return w
}

func commitShuffle(t *testing.T, w ShuffleWriter) string {
	t.Helper()
	loc, err := w.Commit()
	mustDo(t, err)
	return loc
}

// writeShuffle writes the given records per partition for one attempt of a map
// task, commits, and returns the location.
func writeShuffle(t *testing.T, s Shuffle, mapTask, attempt int, partitions map[int][]KeyValue) string {
	t.Helper()
	w := createShuffleWriter(t, s, mapTask, attempt)
	for p, kvs := range partitions {
		for _, kv := range kvs {
			mustDo(t, w.Write(p, kv))
		}
	}
	return commitShuffle(t, w)
}

func readShuffle(t *testing.T, s Shuffle, location string, partition int) []KeyValue {
	t.Helper()
	kvs, err := collect(s.Read(location, partition))
	mustDo(t, err)
	return kvs
}

func createOutputWriter(t *testing.T, o Output, reduceTask, attempt int) OutputWriter {
	t.Helper()
	w, err := o.Create(reduceTask, attempt)
	mustDo(t, err)
	return w
}

// writeOutput writes kvs for one attempt of a reduce task and commits.
func writeOutput(t *testing.T, o Output, reduceTask, attempt int, kvs []KeyValue) {
	t.Helper()
	w := createOutputWriter(t, o, reduceTask, attempt)
	for _, kv := range kvs {
		mustDo(t, w.Write(kv))
	}
	mustDo(t, w.Commit())
}

func assertCommitted(t *testing.T, o outputUnderTest, reduceTask int, want []KeyValue) {
	t.Helper()
	got, ok := o.result(reduceTask)
	if !ok {
		t.Fatalf("reduce task %d: nothing committed", reduceTask)
	}
	assertRecords(t, got, want)
}

func assertNotCommitted(t *testing.T, o outputUnderTest, reduceTask int) {
	t.Helper()
	if got, ok := o.result(reduceTask); ok {
		t.Fatalf("reduce task %d: expected nothing committed, got %v", reduceTask, got)
	}
}

// collect drains an iterator, stopping at the first error.
func collect(seq iter.Seq2[KeyValue, error]) ([]KeyValue, error) {
	var kvs []KeyValue
	for kv, err := range seq {
		if err != nil {
			return kvs, err
		}
		kvs = append(kvs, kv)
	}
	return kvs, nil
}

// assertRecords compares records in order. nil and empty are treated as equal.
func assertRecords(t *testing.T, got, want []KeyValue) {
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
