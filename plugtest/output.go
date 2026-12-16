package plugtest

import (
	"testing"

	"github.com/LucasNobrega/mapreduce"
)

// TestOutput checks that an Output implementation keeps the contract. Call it
// from a test of the implementation. newOutput must return a fresh, empty
// output on every call.
func TestOutput(t *testing.T, newOutput func(t *testing.T) OutputUnderTest) {
	cases := []struct {
		name string
		test func(t *testing.T, o OutputUnderTest)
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

func outputCommittedRecordsAreVisibleInOrder(t *testing.T, o OutputUnderTest) {
	want := []mapreduce.KeyValue{{Key: "pear", Value: "1"}, {Key: "apple", Value: "2"}}

	writeOutput(t, o.Output, 0, 0, want)

	assertCommitted(t, o, 0, want)
}

func outputUncommittedRecordsAreInvisible(t *testing.T, o OutputUnderTest) {
	w := createOutputWriter(t, o.Output, 0, 0)
	mustDo(t, w.Write(mapreduce.KeyValue{Key: "a", Value: "1"}))

	assertNotCommitted(t, o, 0)
}

func outputAbortedRecordsAreInvisible(t *testing.T, o OutputUnderTest) {
	w := createOutputWriter(t, o.Output, 0, 0)
	mustDo(t, w.Write(mapreduce.KeyValue{Key: "a", Value: "1"}))
	mustDo(t, w.Abort())

	assertNotCommitted(t, o, 0)
}

func outputEmptyCommitIsVisibleAsEmpty(t *testing.T, o OutputUnderTest) {
	writeOutput(t, o.Output, 0, 0, nil)

	assertCommitted(t, o, 0, nil)
}

func outputReduceTasksDoNotMix(t *testing.T, o OutputUnderTest) {
	writeOutput(t, o.Output, 0, 0, []mapreduce.KeyValue{{Key: "a", Value: "reduce 0"}})
	writeOutput(t, o.Output, 1, 0, []mapreduce.KeyValue{{Key: "a", Value: "reduce 1"}})

	assertCommitted(t, o, 0, []mapreduce.KeyValue{{Key: "a", Value: "reduce 0"}})
	assertCommitted(t, o, 1, []mapreduce.KeyValue{{Key: "a", Value: "reduce 1"}})
}

func outputTwoCommittedAttemptsLeaveOneCopy(t *testing.T, o OutputUnderTest) {
	// Reduce is deterministic, so both attempts produce the same records.
	records := []mapreduce.KeyValue{{Key: "a", Value: "1"}, {Key: "b", Value: "2"}}

	writeOutput(t, o.Output, 0, 0, records)
	writeOutput(t, o.Output, 0, 1, records)

	assertCommitted(t, o, 0, records) // once, not appended twice
}

func outputWriteAfterCommitFails(t *testing.T, o OutputUnderTest) {
	w := createOutputWriter(t, o.Output, 0, 0)
	mustDo(t, w.Commit())

	if err := w.Write(mapreduce.KeyValue{Key: "late", Value: "1"}); err == nil {
		t.Fatal("Write after Commit: got no error")
	}
}

func createOutputWriter(t *testing.T, o mapreduce.Output, reduceTask, attempt int) mapreduce.OutputWriter {
	t.Helper()
	w, err := o.Create(reduceTask, attempt)
	mustDo(t, err)
	return w
}

// writeOutput writes kvs for one attempt of a reduce task and commits.
func writeOutput(t *testing.T, o mapreduce.Output, reduceTask, attempt int, kvs []mapreduce.KeyValue) {
	t.Helper()
	w := createOutputWriter(t, o, reduceTask, attempt)
	for _, kv := range kvs {
		mustDo(t, w.Write(kv))
	}
	mustDo(t, w.Commit())
}

func assertCommitted(t *testing.T, o OutputUnderTest, reduceTask int, want []mapreduce.KeyValue) {
	t.Helper()
	got, ok := o.Result(reduceTask)
	if !ok {
		t.Fatalf("reduce task %d: nothing committed", reduceTask)
	}
	assertRecords(t, got, want)
}

func assertNotCommitted(t *testing.T, o OutputUnderTest, reduceTask int) {
	t.Helper()
	if got, ok := o.Result(reduceTask); ok {
		t.Fatalf("reduce task %d: expected nothing committed, got %v", reduceTask, got)
	}
}
