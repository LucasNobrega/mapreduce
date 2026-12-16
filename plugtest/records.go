package plugtest

import (
	"iter"
	"slices"
	"testing"

	"github.com/LucasNobrega/mapreduce"
)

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
