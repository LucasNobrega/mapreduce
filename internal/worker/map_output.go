package worker

import (
	"fmt"

	"github.com/LucasNobrega/mapreduce"
)

// mapOutput gathers what Map emits, by partition. emit cannot return an error,
// so a partition number out of range is kept in err, for the caller to check.
type mapOutput struct {
	partitions [][]mapreduce.KeyValue
	partition  mapreduce.PartitionFunc
	err        error
}

func newMapOutput(partition mapreduce.PartitionFunc, nReduce int) *mapOutput {
	return &mapOutput{partitions: make([][]mapreduce.KeyValue, nReduce), partition: partition}
}

func (o *mapOutput) emit(key, value string) {
	if o.err != nil {
		return
	}
	p := o.partition(key, len(o.partitions))
	if p < 0 || p >= len(o.partitions) {
		o.err = fmt.Errorf("partition function sent key %q to partition %d, want 0 to %d", key, p, len(o.partitions)-1)
		return
	}
	o.partitions[p] = append(o.partitions[p], mapreduce.KeyValue{Key: key, Value: value})
}
