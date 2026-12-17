package mapreduce

import "iter"

// The plug-in points of the library: where input comes from (Input), how map
// output reaches the reducers (Shuffle) and where results go (Output).
// Package plugtest checks that an implementation has the behaviour described here.

// KeyValue is one record: an input record, an intermediate pair or an output pair.
type KeyValue struct {
	Key   string
	Value string
}

// Input is where a job's records come from. It divides the input into splits,
// one per map task. A split is an opaque string that only this Input
// understands: a file name, a byte range, a database shard.
//
// Implementations must be safe for concurrent use.
type Input interface {
	// Splits lists the splits, one per map task, the same ones in the same
	// order every time.
	Splits() ([]string, error)

	// Read yields the records of one split, in order. On failure it yields
	// (KeyValue{}, err) once and stops. An unknown split is an error. Reading
	// a split again yields the same records: a task that runs again must see
	// the same input.
	Read(split string) iter.Seq2[KeyValue, error]
}

// Shuffle carries map output to the reducers. Each attempt of a map task writes
// through its own ShuffleWriter. Committing produces a location, an opaque
// string that only this Shuffle understands. Committed data is never modified.
//
// Implementations must be safe for concurrent use.
type Shuffle interface {
	// Create opens a writer for one attempt of one map task. Different
	// (mapTask, attempt) pairs never share a location.
	Create(mapTask, attempt int) (ShuffleWriter, error)

	// Read yields one partition of the output committed at location, in the
	// order it was written. A partition that received no records is empty.
	// An unknown location is an error.
	Read(location string, partition int) iter.Seq2[KeyValue, error]

	// Durable reports whether committed output survives the death of the
	// worker that wrote it. If not, a dead worker's completed map tasks must
	// be run again.
	Durable() bool
}

// ShuffleWriter writes the output of one map task attempt. It is used by a
// single goroutine. Nothing it writes is visible to readers until Commit.
type ShuffleWriter interface {
	// Write appends kv to a partition.
	Write(partition int, kv KeyValue) error

	// Commit atomically publishes everything written and returns its location.
	Commit() (location string, err error)

	// Abort discards everything written. After Commit it does nothing, so
	// `defer w.Abort()` is safe.
	Abort() error
}

// Output is where a job's results go: one part per reduce task.
//
// Implementations must be safe for concurrent use.
type Output interface {
	// Create opens a writer for one attempt of one reduce task.
	Create(reduceTask, attempt int) (OutputWriter, error)
}

// OutputWriter writes the results of one reduce task attempt. It is used by a
// single goroutine. Nothing it writes is visible until Commit. If two attempts
// of the same reduce task commit, the result holds one copy, not both: Reduce
// is expected to be deterministic, so either copy is correct.
type OutputWriter interface {
	// Write appends kv to the reduce task's results.
	Write(kv KeyValue) error

	// Commit atomically publishes everything written.
	Commit() error

	// Abort discards everything written. After Commit it does nothing, so
	// `defer w.Abort()` is safe.
	Abort() error
}
