package mapreduce

import "fmt"

// mapOutput gathers what Map emits, by partition. emit cannot return an error,
// so a partition number out of range is kept in err, for the caller to check.
type mapOutput struct {
	partitions [][]KeyValue
	partition  PartitionFunc
	err        error
}

func newMapOutput(partition PartitionFunc, nReduce int) *mapOutput {
	return &mapOutput{partitions: make([][]KeyValue, nReduce), partition: partition}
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
	o.partitions[p] = append(o.partitions[p], KeyValue{Key: key, Value: value})
}
