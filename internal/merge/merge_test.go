package merge

import (
	"errors"
	"iter"
	"slices"
	"strings"
	"testing"

	"github.com/LucasNobrega/mapreduce"
)

func TestMergeStopsAtTheFirstStreamError(t *testing.T) {
	broken := errors.New("connection lost")
	m := New([]iter.Seq2[mapreduce.KeyValue, error]{
		failingStream{records: []mapreduce.KeyValue{{Key: "a", Value: "0"}}, err: broken}.all,
		stream(mapreduce.KeyValue{Key: "b", Value: "1"}),
	})
	defer m.Close()

	keys := drainKeys(m)

	if !errors.Is(m.Err(), broken) {
		t.Fatalf("Err() = %v, want %v", m.Err(), broken)
	}
	if !slices.Equal(keys, []string{"a"}) {
		t.Fatalf("keys = %v, want the merge to stop after %q", keys, "a")
	}
}

func TestMergeRejectsAnUnstream(t *testing.T) {
	m := New([]iter.Seq2[mapreduce.KeyValue, error]{
		stream(mapreduce.KeyValue{Key: "b", Value: "0"}, mapreduce.KeyValue{Key: "a", Value: "0"}),
	})
	defer m.Close()

	drainKeys(m)

	if m.Err() == nil || !strings.Contains(m.Err().Error(), "not sorted") {
		t.Fatalf("Err() = %v, want a 'not sorted' error", m.Err())
	}
}

// drainKeys reads the merge to the end, one key at a time.
func drainKeys(m *Merge) []string {
	var keys []string
	for key, ok := m.NextKey(); ok; key, ok = m.NextKey() {
		keys = append(keys, key)
		m.SkipKey(key)
	}
	return keys
}

// stream yields records in the order given, with no error.
func stream(records ...mapreduce.KeyValue) iter.Seq2[mapreduce.KeyValue, error] {
	return failingStream{records: records}.all
}
