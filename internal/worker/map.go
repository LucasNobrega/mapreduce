package worker

import (
	"context"
	"fmt"

	"github.com/LucasNobrega/mapreduce"
	"github.com/LucasNobrega/mapreduce/internal/coordinator"
)

// runMap calls Map on every record of the split, sorts each partition by key,
// and commits the partitions to the shuffle. It returns where they were committed.
func (w *Worker) runMap(ctx context.Context, a coordinator.Assignment) (string, error) {
	partitions, err := w.mapSplit(ctx, a.Split, a.NReduce)
	if err != nil {
		return "", err
	}
	sortEachByKey(partitions)
	return w.writeShuffle(a, partitions)
}

// mapSplit calls Map on every record of the split and gathers what it emits,
// by partition. It stops between records once ctx is done.
func (w *Worker) mapSplit(ctx context.Context, split string, nReduce int) ([][]mapreduce.KeyValue, error) {
	out := newMapOutput(w.partitionFunc(), nReduce)
	for kv, err := range w.Input.Read(split) {
		if err != nil {
			return nil, err
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if err := w.Job.Map(ctx, kv.Key, kv.Value, out.emit); err != nil {
			return nil, fmt.Errorf("map record %q: %w", kv.Key, err)
		}
		if out.err != nil {
			return nil, out.err
		}
	}
	return out.partitions, nil
}

func (w *Worker) partitionFunc() mapreduce.PartitionFunc {
	if w.Job.Partition != nil {
		return w.Job.Partition
	}
	return hashPartition
}

// writeShuffle writes every partition under this attempt and commits them together.
func (w *Worker) writeShuffle(a coordinator.Assignment, partitions [][]mapreduce.KeyValue) (string, error) {
	writer, err := w.Shuffle.Create(a.Task, a.Attempt)
	if err != nil {
		return "", err
	}
	defer abort(writer)

	for p, records := range partitions {
		for _, kv := range records {
			if err := writer.Write(p, kv); err != nil {
				return "", err
			}
		}
	}
	return writer.Commit()
}
