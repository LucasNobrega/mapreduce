package mapreduce

import (
	"slices"
	"testing"
)

// ---- MemoryShuffle ----

func TestMemoryShuffle(t *testing.T) {
	testShuffleContract(t, newMemoryShuffleForTest)
}

func TestMemoryShuffleIsDurable(t *testing.T) {
	// The data lives in the process, not in a worker, so a worker goroutine
	// dying doesn't lose it.
	if !NewMemoryShuffle().Durable() {
		t.Fatal("MemoryShuffle.Durable() = false, want true")
	}
}

func newMemoryShuffleForTest(*testing.T) Shuffle {
	return NewMemoryShuffle()
}

// ---- MemoryOutput ----

func TestMemoryOutput(t *testing.T) {
	testOutputContract(t, newMemoryOutputForTest)
}

func newMemoryOutputForTest(*testing.T) outputUnderTest {
	out := NewMemoryOutput()
	return outputUnderTest{output: out, result: out.Result}
}

// ---- MemoryInput ----

func TestMemoryInputHasOneSplitPerSlice(t *testing.T) {
	in := NewMemoryInput(
		[]KeyValue{{"a", "1"}},
		[]KeyValue{{"b", "2"}},
		[]KeyValue{{"c", "3"}},
	)

	splits, err := in.Splits()
	mustDo(t, err)

	if len(splits) != 3 {
		t.Fatalf("got %d splits, want 3: %q", len(splits), splits)
	}
	if hasDuplicates(splits) {
		t.Fatalf("splits are not distinct: %q", splits)
	}
}

func TestMemoryInputReadsEachSplitInOrder(t *testing.T) {
	first := []KeyValue{{"line 1", "x"}, {"line 2", "y"}}
	second := []KeyValue{{"line 1", "z"}}
	in := NewMemoryInput(first, second)

	splits, err := in.Splits()
	mustDo(t, err)

	assertRecords(t, readInput(t, in, splits[0]), first)
	assertRecords(t, readInput(t, in, splits[1]), second)
}

func TestMemoryInputEmptySplitYieldsNothing(t *testing.T) {
	in := NewMemoryInput(nil)

	splits, err := in.Splits()
	mustDo(t, err)

	assertRecords(t, readInput(t, in, splits[0]), nil)
}

func TestMemoryInputWithNoSplits(t *testing.T) {
	splits, err := NewMemoryInput().Splits()
	mustDo(t, err)

	if len(splits) != 0 {
		t.Fatalf("got splits %q, want none", splits)
	}
}

func TestMemoryInputUnknownSplitIsAnError(t *testing.T) {
	in := NewMemoryInput([]KeyValue{{"a", "1"}})

	if _, err := collect(in.Read("no-such-split")); err == nil {
		t.Fatal("reading an unknown split: got no error")
	}
}

func TestMemoryInputReaderCanStopEarly(t *testing.T) {
	all := []KeyValue{{"a", "1"}, {"b", "2"}}
	in := NewMemoryInput(all)
	splits, err := in.Splits()
	mustDo(t, err)

	// An iterator that ignores the stop signal makes this loop panic.
	for _, err := range in.Read(splits[0]) {
		mustDo(t, err)
		break
	}

	assertRecords(t, readInput(t, in, splits[0]), all)
}

func readInput(t *testing.T, in Input, split string) []KeyValue {
	t.Helper()
	kvs, err := collect(in.Read(split))
	mustDo(t, err)
	return kvs
}

func hasDuplicates(s []string) bool {
	sorted := slices.Sorted(slices.Values(s))
	return len(slices.Compact(sorted)) != len(s)
}
