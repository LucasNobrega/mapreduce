package plugtest

import (
	"slices"
	"sync"
	"testing"

	"github.com/LucasNobrega/mapreduce"
)

// TestInput checks that an Input implementation keeps the contract. Call it
// from a test of the implementation. newInput must return an Input holding
// the given splits, in order: the i-th split it lists yields one record per
// value of splits[i], in order. Values are single lines of text. The suite
// checks values, not keys, since each Input decides what its keys are.
func TestInput(t *testing.T, newInput func(t *testing.T, splits [][]string) mapreduce.Input) {
	cases := []struct {
		name string
		test func(t *testing.T, newInput func(t *testing.T, splits [][]string) mapreduce.Input)
	}{
		{"SplitsAreListedInOrder", inputSplitsAreListedInOrder},
		{"ValuesComeBackExactly", inputValuesComeBackExactly},
		{"SplitsAreTheSameEveryTime", inputSplitsAreTheSameEveryTime},
		{"ReadingAgainYieldsTheSameRecords", inputReadingAgainYieldsTheSameRecords},
		{"EmptySplitYieldsNothing", inputEmptySplitYieldsNothing},
		{"NoSplits", inputNoSplits},
		{"UnknownSplitIsOneError", inputUnknownSplitIsOneError},
		{"ReaderCanStopEarly", inputReaderCanStopEarly},
		{"ConcurrentReadsAgree", inputConcurrentReadsAgree},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) { c.test(t, newInput) })
	}
}

func inputSplitsAreListedInOrder(t *testing.T, newInput func(*testing.T, [][]string) mapreduce.Input) {
	want := [][]string{{"first a", "first b"}, {"second"}, {"third a", "third b", "third c"}}
	in := newInput(t, want)

	splits := listSplits(t, in)

	if len(splits) != len(want) {
		t.Fatalf("got %d splits, want %d: %q", len(splits), len(want), splits)
	}
	if len(slices.Compact(slices.Sorted(slices.Values(splits)))) != len(splits) {
		t.Fatalf("splits are not distinct: %q", splits)
	}
	for i, split := range splits {
		assertValues(t, readSplit(t, in, split), want[i])
	}
}

func inputValuesComeBackExactly(t *testing.T, newInput func(*testing.T, [][]string) mapreduce.Input) {
	want := []string{"", "  spaces  ", "tab\there", "ünïcödé", "key:value"}
	in := newInput(t, [][]string{want})

	assertValues(t, readSplit(t, in, listSplits(t, in)[0]), want)
}

func inputSplitsAreTheSameEveryTime(t *testing.T, newInput func(*testing.T, [][]string) mapreduce.Input) {
	in := newInput(t, [][]string{{"a"}, {"b"}})

	if first, second := listSplits(t, in), listSplits(t, in); !slices.Equal(first, second) {
		t.Fatalf("Splits changed between calls: %q, then %q", first, second)
	}
}

// A task that runs again must see the same records, keys included.
func inputReadingAgainYieldsTheSameRecords(t *testing.T, newInput func(*testing.T, [][]string) mapreduce.Input) {
	in := newInput(t, [][]string{{"a", "b", "a"}})
	split := listSplits(t, in)[0]

	assertRecords(t, readSplit(t, in, split), readSplit(t, in, split))
}

func inputEmptySplitYieldsNothing(t *testing.T, newInput func(*testing.T, [][]string) mapreduce.Input) {
	in := newInput(t, [][]string{{"a"}, {}, {"c"}})

	assertValues(t, readSplit(t, in, listSplits(t, in)[1]), nil)
}

func inputNoSplits(t *testing.T, newInput func(*testing.T, [][]string) mapreduce.Input) {
	if splits := listSplits(t, newInput(t, nil)); len(splits) != 0 {
		t.Fatalf("got splits %q, want none", splits)
	}
}

func inputUnknownSplitIsOneError(t *testing.T, newInput func(*testing.T, [][]string) mapreduce.Input) {
	in := newInput(t, [][]string{{"a"}})

	var yields []error
	for _, err := range in.Read("no-such-split") {
		yields = append(yields, err)
	}

	if len(yields) != 1 || yields[0] == nil {
		t.Fatalf("reading an unknown split yielded %v, want exactly one error", yields)
	}
}

func inputReaderCanStopEarly(t *testing.T, newInput func(*testing.T, [][]string) mapreduce.Input) {
	in := newInput(t, [][]string{{"a", "b", "c"}})
	split := listSplits(t, in)[0]

	// An iterator that ignores the stop signal makes this loop panic.
	for _, err := range in.Read(split) {
		mustDo(t, err)
		break
	}

	assertValues(t, readSplit(t, in, split), []string{"a", "b", "c"})
}

func inputConcurrentReadsAgree(t *testing.T, newInput func(*testing.T, [][]string) mapreduce.Input) {
	in := newInput(t, [][]string{{"a", "b"}, {"c"}, {"d", "e", "f"}})
	splits := listSplits(t, in)
	want := make([][]mapreduce.KeyValue, len(splits))
	for i, split := range splits {
		want[i] = readSplit(t, in, split)
	}

	var wg sync.WaitGroup
	got := make([][][]mapreduce.KeyValue, 8)
	errs := make([]error, len(got))
	for g := range got {
		wg.Go(func() { got[g], errs[g] = readAll(in, splits) })
	}
	wg.Wait()

	for g := range got {
		mustDo(t, errs[g])
		for i := range splits {
			assertRecords(t, got[g][i], want[i])
		}
	}
}

func listSplits(t *testing.T, in mapreduce.Input) []string {
	t.Helper()
	splits, err := in.Splits()
	mustDo(t, err)
	return splits
}

func readSplit(t *testing.T, in mapreduce.Input, split string) []mapreduce.KeyValue {
	t.Helper()
	kvs, err := collect(in.Read(split))
	mustDo(t, err)
	return kvs
}

// readAll reads every split, for a goroutine that can't call t.Fatal.
func readAll(in mapreduce.Input, splits []string) ([][]mapreduce.KeyValue, error) {
	all := make([][]mapreduce.KeyValue, len(splits))
	for i, split := range splits {
		kvs, err := collect(in.Read(split))
		if err != nil {
			return nil, err
		}
		all[i] = kvs
	}
	return all, nil
}

func assertValues(t *testing.T, records []mapreduce.KeyValue, want []string) {
	t.Helper()
	var got []string
	for _, kv := range records {
		got = append(got, kv.Value)
	}
	if !slices.Equal(got, want) {
		t.Fatalf("values:\n got  %q\n want %q", got, want)
	}
}
