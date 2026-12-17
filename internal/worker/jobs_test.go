package worker

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"iter"
	"slices"
	"strings"
	"time"

	"github.com/LucasNobrega/mapreduce"
)

// testWorker builds a worker running word count: Map emits (word, "1"),
// Reduce emits the number of values.
func testWorker(coord CoordinatorClient, input mapreduce.Input, shuffle mapreduce.Shuffle, output mapreduce.Output) *Worker {
	return &Worker{
		Coordinator:  coord,
		Job:          mapreduce.Job{Map: countWords, Reduce: countValues},
		Input:        input,
		Shuffle:      shuffle,
		Output:       output,
		WaitInterval: time.Millisecond,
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
	emit(fmt.Sprint(n))
	return nil
}

func joinValues(ctx context.Context, key string, values iter.Seq[string], emit func(value string)) error {
	emit(strings.Join(slices.Collect(values), ","))
	return nil
}

func firstValueOnly(ctx context.Context, key string, values iter.Seq[string], emit func(value string)) error {
	for v := range values {
		emit(v)
		break
	}
	return nil
}

// interleavedValues is above 12, where Go's sort stops using insertion sort,
// which happens to be stable: an unstable sort would reorder the values.
const interleavedValues = 20

// emitInterleaved emits b0 a0 b1 a1 ..., so sorting by key must keep each key's values in order.
func emitInterleaved(ctx context.Context, key, value string, emit func(key, value string)) error {
	for i := range interleavedValues {
		emit("b", fmt.Sprint(i))
		emit("a", fmt.Sprint(i))
	}
	return nil
}

func failingMap(ctx context.Context, key, value string, emit func(key, value string)) error {
	return errors.New("bad record")
}

func failingReduce(ctx context.Context, key string, values iter.Seq[string], emit func(value string)) error {
	return errors.New("reduce broke")
}

// splitAtM sends keys before "m" to partition 0, the rest to partition 1.
func splitAtM(key string, nReduce int) int {
	if key < "m" {
		return 0
	}
	return 1
}

func alwaysPartitionTwo(key string, nReduce int) int { return 2 }

func fnvPartition(key string, nReduce int) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() % uint32(nReduce))
}
