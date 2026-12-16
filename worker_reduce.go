package mapreduce

import (
	"fmt"
	"iter"
)

// runReduce merges this task's partition from every map task's output, calls
// Reduce once per key in key order, and commits the result to the output.
func (w *worker) runReduce(a assignment) error {
	merged := newSortedMerge(w.partitionReaders(a))
	defer merged.close()

	out, err := w.output.Create(a.Task, a.Attempt)
	if err != nil {
		return err
	}
	defer abort(out)

	if err := w.reduceAll(merged, out); err != nil {
		return err
	}
	return out.Commit()
}

// partitionReaders opens this reduce task's partition in every map task's output.
func (w *worker) partitionReaders(a assignment) []iter.Seq2[KeyValue, error] {
	readers := make([]iter.Seq2[KeyValue, error], len(a.Locations))
	for i, location := range a.Locations {
		readers[i] = w.shuffle.Read(location, a.Task)
	}
	return readers
}

// reduceAll calls Reduce once per key of the merged stream, and writes what it emits.
func (w *worker) reduceAll(merged *sortedMerge, out OutputWriter) error {
	for {
		key, ok := merged.nextKey()
		if !ok {
			return merged.err
		}

		emitted := &reduceOutput{writer: out, key: key}
		if err := w.job.Reduce(key, merged.valuesOf(key), emitted.emit); err != nil {
			return fmt.Errorf("reduce key %q: %w", key, err)
		}
		if emitted.err != nil {
			return emitted.err
		}
		merged.skipKey(key) // Reduce may have stopped before the last value
	}
}
