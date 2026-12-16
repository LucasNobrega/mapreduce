package mapreduce

import "fmt"

// runMap calls Map on every record of the split, sorts each partition by key,
// and commits the partitions to the shuffle. It returns where they were committed.
func (w *worker) runMap(a assignment) (string, error) {
	partitions, err := w.mapSplit(a.Split, a.NReduce)
	if err != nil {
		return "", err
	}
	sortEachByKey(partitions)
	return w.writeShuffle(a, partitions)
}

// mapSplit calls Map on every record of the split and gathers what it emits, by partition.
func (w *worker) mapSplit(split string, nReduce int) ([][]KeyValue, error) {
	out := newMapOutput(w.partitionFunc(), nReduce)
	for kv, err := range w.input.Read(split) {
		if err != nil {
			return nil, err
		}
		if err := w.job.Map(kv.Key, kv.Value, out.emit); err != nil {
			return nil, fmt.Errorf("map record %q: %w", kv.Key, err)
		}
		if out.err != nil {
			return nil, out.err
		}
	}
	return out.partitions, nil
}

func (w *worker) partitionFunc() PartitionFunc {
	if w.job.Partition != nil {
		return w.job.Partition
	}
	return hashPartition
}

// writeShuffle writes every partition under this attempt and commits them together.
func (w *worker) writeShuffle(a assignment, partitions [][]KeyValue) (string, error) {
	writer, err := w.shuffle.Create(a.Task, a.Attempt)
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
