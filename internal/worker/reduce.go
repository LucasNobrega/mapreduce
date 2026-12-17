package worker

import (
	"context"
	"fmt"
	"iter"

	"github.com/LucasNobrega/mapreduce"
	"github.com/LucasNobrega/mapreduce/internal/coordinator"
	"github.com/LucasNobrega/mapreduce/internal/merge"
)

// runReduce merges this task's partition from every map task's output, calls
// Reduce once per key in key order, and commits the result to the output.
func (w *Worker) runReduce(ctx context.Context, a coordinator.Assignment) error {
	merged := merge.New(w.partitionReaders(a))
	defer merged.Close()

	out, err := w.Output.Create(a.Task, a.Attempt)
	if err != nil {
		return err
	}
	defer abort(out)

	if err := w.reduceAll(ctx, merged, out); err != nil {
		return err
	}
	return out.Commit()
}

// partitionReaders opens this reduce task's partition in every map task's output.
func (w *Worker) partitionReaders(a coordinator.Assignment) []iter.Seq2[mapreduce.KeyValue, error] {
	readers := make([]iter.Seq2[mapreduce.KeyValue, error], len(a.Locations))
	for i, location := range a.Locations {
		readers[i] = w.Shuffle.Read(location, a.Task)
	}
	return readers
}

// reduceAll calls Reduce once per key of the merged stream, and writes what it
// emits. It stops between keys once ctx is done.
func (w *Worker) reduceAll(ctx context.Context, merged *merge.Merge, out mapreduce.OutputWriter) error {
	for {
		key, ok := merged.NextKey()
		if !ok {
			return merged.Err()
		}
		if err := ctx.Err(); err != nil {
			return err
		}

		emitted := &reduceOutput{writer: out, key: key}
		if err := w.Job.Reduce(ctx, key, merged.ValuesOf(key), emitted.emit); err != nil {
			return fmt.Errorf("reduce key %q: %w", key, err)
		}
		if emitted.err != nil {
			return emitted.err
		}
		merged.SkipKey(key) // Reduce may have stopped before the last value
	}
}
