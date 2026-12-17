package local_test

import (
	"context"
	"errors"
	"iter"
	"strconv"
	"strings"
	"testing"

	"github.com/LucasNobrega/mapreduce"
	"github.com/LucasNobrega/mapreduce/memory"
)

var wordCount = mapreduce.Job{Map: countWords, Reduce: countValues}

// lines is the test input: three splits of a few lines each.
var lines = [][]mapreduce.KeyValue{
	{{Key: "0", Value: "the quick brown fox"}, {Key: "1", Value: "jumps over the lazy dog"}},
	{{Key: "0", Value: "the dog sleeps"}, {Key: "1", Value: ""}, {Key: "2", Value: "a fox and a dog"}},
	{{Key: "0", Value: "quick quick quick"}},
}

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

func panickingMap(ctx context.Context, key, value string, emit func(key, value string)) error {
	panic("map exploded")
}

// referenceCounts counts the words of every split the simple way.
func referenceCounts(splits [][]mapreduce.KeyValue) map[string]int {
	counts := make(map[string]int)
	for _, split := range splits {
		for _, line := range split {
			for word := range strings.FieldsSeq(line.Value) {
				counts[word]++
			}
		}
	}
	return counts
}

// wordCounts reads every reduce task's output. Each word must appear once, in one task.
func wordCounts(t *testing.T, output *memory.Output, reduces int) map[string]int {
	t.Helper()
	counts := make(map[string]int)
	for r := range reduces {
		results, ok := output.Result(r)
		if !ok {
			t.Fatalf("reduce task %d committed no output", r)
		}
		for _, kv := range results {
			if _, seen := counts[kv.Key]; seen {
				t.Fatalf("word %q appears more than once in the output", kv.Key)
			}
			n, err := strconv.Atoi(kv.Value)
			mustDo(t, err)
			counts[kv.Key] = n
		}
	}
	return counts
}

func assertCounts(t *testing.T, got, want map[string]int) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("got %d words, want %d:\n got  %v\n want %v", len(got), len(want), got, want)
	}
	for word, n := range want {
		if got[word] != n {
			t.Fatalf("count of %q = %d, want %d", word, got[word], n)
		}
	}
}

func mustDo(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
