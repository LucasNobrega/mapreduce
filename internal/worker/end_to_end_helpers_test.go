package worker_test

import (
	"context"
	"errors"
	"iter"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/LucasNobrega/mapreduce"
	"github.com/LucasNobrega/mapreduce/internal/coordinator"
	"github.com/LucasNobrega/mapreduce/memory"
)

var wordCount = mapreduce.Job{Map: countWords, Reduce: countValues}

func countWords(ctx context.Context, key, value string, emit func(key, value string)) error {
	for word := range strings.FieldsSeq(value) {
		emit(word, "1")
	}
	return nil
}

func countValues(ctx context.Context, key string, values iter.Seq[string], emit func(value string)) error {
	n := 0
	for range values {
		n++
	}
	emit(strconv.Itoa(n))
	return nil
}

func failingMap(ctx context.Context, key, value string, emit func(key, value string)) error {
	return errors.New("bad record")
}

func newCoordinator(t *testing.T, input mapreduce.Input, nReduce int, opts coordinator.Options) *coordinator.Coordinator {
	t.Helper()
	splits, err := input.Splits()
	mustDo(t, err)
	c, err := coordinator.New(splits, nReduce, opts)
	mustDo(t, err)
	return c
}

// allResults gathers every reduce task's output, sorted by key.
func allResults(t *testing.T, o *memory.Output, nReduce int) []mapreduce.KeyValue {
	t.Helper()
	var all []mapreduce.KeyValue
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

func keyOrder(a, b mapreduce.KeyValue) int { return strings.Compare(a.Key, b.Key) }

// assertDone fails unless the coordinator's job has ended.
func assertDone(t *testing.T, c *coordinator.Coordinator) {
	t.Helper()
	select {
	case <-c.Done():
	default:
		t.Fatal("the job has not ended")
	}
}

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
