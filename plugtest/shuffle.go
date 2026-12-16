package plugtest

import (
	"fmt"
	"sync"
	"testing"

	"github.com/LucasNobrega/mapreduce"
)

// TestShuffle checks that a Shuffle implementation keeps the contract. Call it
// from a test of the implementation. newShuffle must return a fresh, empty
// shuffle on every call.
func TestShuffle(t *testing.T, newShuffle func(t *testing.T) mapreduce.Shuffle) {
	cases := []struct {
		name string
		test func(t *testing.T, s mapreduce.Shuffle)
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

func shuffleReadReturnsCommittedRecordsInOrder(t *testing.T, s mapreduce.Shuffle) {
	// Duplicate keys and unsorted order: the shuffle must neither sort nor merge.
	want := []mapreduce.KeyValue{{Key: "pear", Value: "1"}, {Key: "apple", Value: "2"}, {Key: "pear", Value: "3"}}

	loc := writeShuffle(t, s, 0, 0, map[int][]mapreduce.KeyValue{0: want})

	assertRecords(t, readShuffle(t, s, loc, 0), want)
}

func shufflePartitionsDoNotMix(t *testing.T, s mapreduce.Shuffle) {
	w := createShuffleWriter(t, s, 0, 0)
	// Interleave writes across partitions.
	mustDo(t, w.Write(0, mapreduce.KeyValue{Key: "a", Value: "1"}))
	mustDo(t, w.Write(1, mapreduce.KeyValue{Key: "b", Value: "2"}))
	mustDo(t, w.Write(0, mapreduce.KeyValue{Key: "c", Value: "3"}))
	mustDo(t, w.Write(2, mapreduce.KeyValue{Key: "d", Value: "4"}))
	loc := commitShuffle(t, w)

	assertRecords(t, readShuffle(t, s, loc, 0), []mapreduce.KeyValue{{Key: "a", Value: "1"}, {Key: "c", Value: "3"}})
	assertRecords(t, readShuffle(t, s, loc, 1), []mapreduce.KeyValue{{Key: "b", Value: "2"}})
	assertRecords(t, readShuffle(t, s, loc, 2), []mapreduce.KeyValue{{Key: "d", Value: "4"}})
}

func shuffleEmptyPartitionReadsAsEmpty(t *testing.T, s mapreduce.Shuffle) {
	loc := writeShuffle(t, s, 0, 0, map[int][]mapreduce.KeyValue{0: {{Key: "a", Value: "1"}}})

	assertRecords(t, readShuffle(t, s, loc, 7), nil)
}

func shuffleUnknownLocationIsAnError(t *testing.T, s mapreduce.Shuffle) {
	if _, err := collect(s.Read("no-such-location", 0)); err == nil {
		t.Fatal("reading an unknown location: got no error")
	}
}

func shuffleEachAttemptGetsItsOwnLocation(t *testing.T, s mapreduce.Shuffle) {
	first := []mapreduce.KeyValue{{Key: "a", Value: "from attempt 0"}}
	second := []mapreduce.KeyValue{{Key: "a", Value: "from attempt 1"}}

	loc0 := writeShuffle(t, s, 3, 0, map[int][]mapreduce.KeyValue{0: first})
	loc1 := writeShuffle(t, s, 3, 1, map[int][]mapreduce.KeyValue{0: second})

	if loc0 == loc1 {
		t.Fatalf("two attempts of the same map task share location %q", loc0)
	}
	assertRecords(t, readShuffle(t, s, loc0, 0), first)
	assertRecords(t, readShuffle(t, s, loc1, 0), second)
}

func shuffleEachMapTaskGetsItsOwnLocation(t *testing.T, s mapreduce.Shuffle) {
	loc0 := writeShuffle(t, s, 0, 0, map[int][]mapreduce.KeyValue{0: {{Key: "a", Value: "map 0"}}})
	loc1 := writeShuffle(t, s, 1, 0, map[int][]mapreduce.KeyValue{0: {{Key: "a", Value: "map 1"}}})

	if loc0 == loc1 {
		t.Fatalf("two map tasks share location %q", loc0)
	}
	assertRecords(t, readShuffle(t, s, loc0, 0), []mapreduce.KeyValue{{Key: "a", Value: "map 0"}})
	assertRecords(t, readShuffle(t, s, loc1, 0), []mapreduce.KeyValue{{Key: "a", Value: "map 1"}})
}

func shuffleWriteAfterCommitFails(t *testing.T, s mapreduce.Shuffle) {
	w := createShuffleWriter(t, s, 0, 0)
	commitShuffle(t, w)

	if err := w.Write(0, mapreduce.KeyValue{Key: "late", Value: "1"}); err == nil {
		t.Fatal("Write after Commit: got no error")
	}
}

func shuffleCommitAfterAbortFails(t *testing.T, s mapreduce.Shuffle) {
	w := createShuffleWriter(t, s, 0, 0)
	mustDo(t, w.Write(0, mapreduce.KeyValue{Key: "a", Value: "1"}))
	mustDo(t, w.Abort())

	if _, err := w.Commit(); err == nil {
		t.Fatal("Commit after Abort: got no error")
	}
}

func shuffleReaderCanStopEarly(t *testing.T, s mapreduce.Shuffle) {
	all := []mapreduce.KeyValue{{Key: "a", Value: "1"}, {Key: "b", Value: "2"}, {Key: "c", Value: "3"}}
	loc := writeShuffle(t, s, 0, 0, map[int][]mapreduce.KeyValue{0: all})

	// An iterator that ignores the stop signal makes this loop panic.
	for _, err := range s.Read(loc, 0) {
		mustDo(t, err)
		break
	}

	// Stopping early must not consume or damage the data.
	assertRecords(t, readShuffle(t, s, loc, 0), all)
}

func shuffleConcurrentWritersDoNotInterfere(t *testing.T, s mapreduce.Shuffle) {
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
func writeNumbered(s mapreduce.Shuffle, m, partitions, perPartition int) (string, error) {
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
func numbered(m, p, n int) []mapreduce.KeyValue {
	kvs := make([]mapreduce.KeyValue, n)
	for i := range kvs {
		kvs[i] = mapreduce.KeyValue{Key: fmt.Sprintf("m%d-p%d", m, p), Value: fmt.Sprint(i)}
	}
	return kvs
}

func createShuffleWriter(t *testing.T, s mapreduce.Shuffle, mapTask, attempt int) mapreduce.ShuffleWriter {
	t.Helper()
	w, err := s.Create(mapTask, attempt)
	mustDo(t, err)
	return w
}

func commitShuffle(t *testing.T, w mapreduce.ShuffleWriter) string {
	t.Helper()
	loc, err := w.Commit()
	mustDo(t, err)
	return loc
}

// writeShuffle writes the given records per partition for one attempt of a map
// task, commits, and returns the location.
func writeShuffle(t *testing.T, s mapreduce.Shuffle, mapTask, attempt int, partitions map[int][]mapreduce.KeyValue) string {
	t.Helper()
	w := createShuffleWriter(t, s, mapTask, attempt)
	for p, kvs := range partitions {
		for _, kv := range kvs {
			mustDo(t, w.Write(p, kv))
		}
	}
	return commitShuffle(t, w)
}

func readShuffle(t *testing.T, s mapreduce.Shuffle, location string, partition int) []mapreduce.KeyValue {
	t.Helper()
	kvs, err := collect(s.Read(location, partition))
	mustDo(t, err)
	return kvs
}
