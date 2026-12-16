package mapreduce

import (
	"hash/fnv"
	"slices"
	"strings"
)

// hashPartition is the default PartitionFunc: an FNV-1a hash of the key, modulo nReduce.
func hashPartition(key string, nReduce int) int {
	h := fnv.New32a()
	h.Write([]byte(key)) // a hash never returns a write error
	return int(h.Sum32() % uint32(nReduce))
}

// ponytail: each map task holds its whole output in memory to sort it; spill sorted runs to disk when splits outgrow RAM.
func sortEachByKey(partitions [][]KeyValue) {
	for _, records := range partitions {
		slices.SortStableFunc(records, byKey) // stable: a key's values keep the order Map emitted them in
	}
}

func byKey(a, b KeyValue) int {
	return strings.Compare(a.Key, b.Key)
}

// abort throws away an attempt's output if it was not committed; after a
// successful Commit it does nothing. Its error is dropped: by the time it runs
// the attempt has either committed or failed, and cleanup cannot change that.
func abort(writer interface{ Abort() error }) {
	_ = writer.Abort()
}
