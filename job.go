// Package mapreduce runs MapReduce jobs: user-supplied Map and Reduce functions
// over pluggable input, shuffle and output.
package mapreduce

import (
	"context"
	"iter"
)

// MapFunc processes one input record. The Input decides what a record's key and
// value are (for files: "<file>:<byte offset>" and one line). It may call emit
// any number of times. A returned error fails the task, which is then retried.
//
// ctx is the worker's: it is done when the worker is told to stop, and a Map
// that may run for long should return ctx.Err() then. The worker also checks
// ctx between records, and a task cut short by it is not reported as failed.
type MapFunc func(ctx context.Context, key, value string, emit func(key, value string)) error

// ReduceFunc processes all values for one key. values can be ranged over only
// once. Each emitted value becomes one output pair (key, value). A returned
// error fails the task, which is then retried. ctx is as for MapFunc; the
// worker checks it between keys.
type ReduceFunc func(ctx context.Context, key string, values iter.Seq[string], emit func(value string)) error

// PartitionFunc chooses the reduce task, in [0, nReduce), for a key.
type PartitionFunc func(key string, nReduce int) int

// Job is the user's computation.
type Job struct {
	Map    MapFunc
	Reduce ReduceFunc

	// Partition is optional. Nil means an FNV-1a hash of the key modulo nReduce.
	Partition PartitionFunc
}
