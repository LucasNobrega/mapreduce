package memory

import (
	"slices"
	"testing"

	"github.com/LucasNobrega/mapreduce"
)

func TestInputHasOneSplitPerSlice(t *testing.T) {
	in := NewInput(
		[]mapreduce.KeyValue{{Key: "a", Value: "1"}},
		[]mapreduce.KeyValue{{Key: "b", Value: "2"}},
		[]mapreduce.KeyValue{{Key: "c", Value: "3"}},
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

func TestInputReadsEachSplitInOrder(t *testing.T) {
	first := []mapreduce.KeyValue{{Key: "line 1", Value: "x"}, {Key: "line 2", Value: "y"}}
	second := []mapreduce.KeyValue{{Key: "line 1", Value: "z"}}
	in := NewInput(first, second)

	splits, err := in.Splits()
	mustDo(t, err)

	assertRecords(t, readInput(t, in, splits[0]), first)
	assertRecords(t, readInput(t, in, splits[1]), second)
}

func TestInputEmptySplitYieldsNothing(t *testing.T) {
	in := NewInput(nil)

	splits, err := in.Splits()
	mustDo(t, err)

	assertRecords(t, readInput(t, in, splits[0]), nil)
}

func TestInputWithNoSplits(t *testing.T) {
	splits, err := NewInput().Splits()
	mustDo(t, err)

	if len(splits) != 0 {
		t.Fatalf("got splits %q, want none", splits)
	}
}

func TestInputUnknownSplitIsAnError(t *testing.T) {
	in := NewInput([]mapreduce.KeyValue{{Key: "a", Value: "1"}})

	if _, err := collect(in.Read("no-such-split")); err == nil {
		t.Fatal("reading an unknown split: got no error")
	}
}

func TestInputReaderCanStopEarly(t *testing.T) {
	all := []mapreduce.KeyValue{{Key: "a", Value: "1"}, {Key: "b", Value: "2"}}
	in := NewInput(all)
	splits, err := in.Splits()
	mustDo(t, err)

	// An iterator that ignores the stop signal makes this loop panic.
	for _, err := range in.Read(splits[0]) {
		mustDo(t, err)
		break
	}

	assertRecords(t, readInput(t, in, splits[0]), all)
}

func readInput(t *testing.T, in *Input, split string) []mapreduce.KeyValue {
	t.Helper()
	kvs, err := collect(in.Read(split))
	mustDo(t, err)
	return kvs
}

func hasDuplicates(s []string) bool {
	sorted := slices.Sorted(slices.Values(s))
	return len(slices.Compact(sorted)) != len(s)
}
