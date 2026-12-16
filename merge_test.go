package mapreduce

import (
	"errors"
	"iter"
	"slices"
	"strings"
	"testing"
)

func TestSortedMergeStopsAtTheFirstStreamError(t *testing.T) {
	broken := errors.New("connection lost")
	m := newSortedMerge([]iter.Seq2[KeyValue, error]{
		failingStream{records: []KeyValue{{"a", "0"}}, err: broken}.all,
		yieldRecords([]KeyValue{{"b", "1"}}),
	})
	defer m.close()

	keys := drainKeys(m)

	if !errors.Is(m.err, broken) {
		t.Fatalf("err = %v, want %v", m.err, broken)
	}
	if !slices.Equal(keys, []string{"a"}) {
		t.Fatalf("keys = %v, want the merge to stop after %q", keys, "a")
	}
}

func TestSortedMergeRejectsAnUnsortedStream(t *testing.T) {
	m := newSortedMerge([]iter.Seq2[KeyValue, error]{
		yieldRecords([]KeyValue{{"b", "0"}, {"a", "0"}}),
	})
	defer m.close()

	drainKeys(m)

	if m.err == nil || !strings.Contains(m.err.Error(), "not sorted") {
		t.Fatalf("err = %v, want a 'not sorted' error", m.err)
	}
}

// drainKeys reads the merge to the end, one key at a time.
func drainKeys(m *sortedMerge) []string {
	var keys []string
	for key, ok := m.nextKey(); ok; key, ok = m.nextKey() {
		keys = append(keys, key)
		m.skipKey(key)
	}
	return keys
}

// failingStream yields its records, then err.
type failingStream struct {
	records []KeyValue
	err     error
}

func (s failingStream) all(yield func(KeyValue, error) bool) {
	for _, kv := range s.records {
		if !yield(kv, nil) {
			return
		}
	}
	yield(KeyValue{}, s.err)
}
