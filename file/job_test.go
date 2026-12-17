package file_test

import (
	"context"
	"iter"
	"maps"
	"strconv"
	"strings"
	"testing"

	"github.com/LucasNobrega/mapreduce"
	"github.com/LucasNobrega/mapreduce/file"
	"github.com/LucasNobrega/mapreduce/local"
)

func TestAWordCountRunsOnFiles(t *testing.T) {
	dir := t.TempDir()
	input := file.NewInput(
		writeFile(t, dir, "a.txt", "the quick brown fox\njumps over the lazy dog\n"),
		writeFile(t, dir, "b.txt", "the dog sleeps\n\na fox and a dog"),
	)
	outDir := dir + "/out"
	cfg := local.Config{Input: input, Shuffle: newShuffle(t, dir+"/shuffle"), Output: newOutput(t, outDir), Reduces: 3, Workers: 4}

	mustDo(t, local.Run(context.Background(), mapreduce.Job{Map: countWords, Reduce: countValues}, cfg))

	counts := make(map[string]string)
	read := resultReader(t, outDir)
	for r := range 3 {
		kvs, ok := read(r)
		if !ok {
			t.Fatalf("reduce task %d wrote no file", r)
		}
		for _, kv := range kvs {
			counts[kv.Key] = kv.Value
		}
	}
	want := map[string]string{"the": "3", "quick": "1", "brown": "1", "fox": "2", "jumps": "1", "over": "1", "lazy": "1", "dog": "3", "sleeps": "1", "a": "2", "and": "1"}
	if !maps.Equal(counts, want) {
		t.Fatalf("counts:\n got  %v\n want %v", counts, want)
	}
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
