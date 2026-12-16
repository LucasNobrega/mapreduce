package mapreduce

import (
	"context"
	"fmt"
	"hash/fnv"
	"iter"
	"math/rand/v2"
	"slices"
	"strings"
	"time"
)

// A worker asks the coordinator for tasks and runs them until told to exit.
//
// A map task reads one input split, calls Map on every record, and writes the
// output to the shuffle: one partition per reduce task, each sorted by key.
// A reduce task merges its partition from every map task's output, calls
// Reduce once per key in key order, and writes the result to the output.

// coordinatorClient is the worker's view of the coordinator, whether it is
// called in the same process or over the network.
type coordinatorClient interface {
	requestTask(ctx context.Context) (assignment, error)
	reportCompletion(ctx context.Context, done completion) error
	reportFailure(ctx context.Context, f failure) error
}

const defaultWaitInterval = 100 * time.Millisecond

type worker struct {
	coordinator coordinatorClient
	job         Job
	input       Input
	shuffle     Shuffle
	output      Output

	// waitInterval is how long to wait when the coordinator has no task free,
	// plus up to 50% random jitter (default 100ms).
	waitInterval time.Duration
}

// run asks for tasks and runs them until the coordinator says the job is over.
// A task that fails is reported, and the worker carries on. run returns nil
// when told to exit, ctx's error when ctx ends, and the client's error when
// the coordinator cannot be reached.
func (w *worker) run(ctx context.Context) error {
	for {
		a, err := w.coordinator.requestTask(ctx)
		if err != nil {
			return err
		}

		switch a.Kind {
		case mapTask, reduceTask:
			err = w.runAndReport(ctx, a)
		case waitTask:
			err = w.wait(ctx)
		case exitTask:
			return nil
		default:
			err = fmt.Errorf("worker: unknown assignment kind %v", a.Kind)
		}
		if err != nil {
			return err
		}
	}
}

// runAndReport runs one task and tells the coordinator how it went.
func (w *worker) runAndReport(ctx context.Context, a assignment) error {
	location, err := w.runTask(a)
	if err != nil {
		return w.coordinator.reportFailure(ctx, failure{Kind: a.Kind, Task: a.Task, Attempt: a.Attempt, Err: err.Error()})
	}
	return w.coordinator.reportCompletion(ctx, completion{Kind: a.Kind, Task: a.Task, Attempt: a.Attempt, Location: location})
}

// runTask runs a map or reduce task. A map task returns where its output was committed.
func (w *worker) runTask(a assignment) (location string, err error) {
	if a.Kind == mapTask {
		return w.runMap(a)
	}
	return "", w.runReduce(a)
}

// wait pauses for the wait interval plus up to 50% random jitter, so that
// idle workers don't all ask the coordinator again at the same moment.
func (w *worker) wait(ctx context.Context) error {
	interval := orDefault(w.waitInterval, defaultWaitInterval)
	jitter := rand.N(interval/2 + 1)

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(interval + jitter):
		return nil
	}
}

// ---- Map tasks ----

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

// ponytail: each map task holds its whole output in memory to sort it; spill sorted runs to disk when splits outgrow RAM.
func sortEachByKey(partitions [][]KeyValue) {
	for _, records := range partitions {
		slices.SortStableFunc(records, byKey) // stable: a key's values keep the order Map emitted them in
	}
}

func byKey(a, b KeyValue) int {
	return strings.Compare(a.Key, b.Key)
}

// hashPartition is the default PartitionFunc: an FNV-1a hash of the key, modulo nReduce.
func hashPartition(key string, nReduce int) int {
	h := fnv.New32a()
	h.Write([]byte(key)) // a hash never returns a write error
	return int(h.Sum32() % uint32(nReduce))
}

// ---- Reduce tasks ----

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

// reduceOutput writes what Reduce emits for one key. emit cannot return an
// error, so the first write error is kept in err, for the caller to check.
type reduceOutput struct {
	writer OutputWriter
	key    string
	err    error
}

func (o *reduceOutput) emit(value string) {
	if o.err == nil {
		o.err = o.writer.Write(KeyValue{Key: o.key, Value: value})
	}
}

// abort throws away an attempt's output if it was not committed; after a
// successful Commit it does nothing. Its error is dropped: by the time it runs
// the attempt has either committed or failed, and cleanup cannot change that.
func abort(writer interface{ Abort() error }) {
	_ = writer.Abort()
}

// ---- Calling a coordinator in the same process ----

// localClient calls a coordinator directly, for tests and single-process jobs.
type localClient struct {
	c *coordinator
}

func (l localClient) requestTask(ctx context.Context) (assignment, error) {
	if err := ctx.Err(); err != nil {
		return assignment{}, err
	}
	return l.c.requestTask(), nil
}

func (l localClient) reportCompletion(ctx context.Context, done completion) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return l.c.reportCompletion(done)
}

func (l localClient) reportFailure(ctx context.Context, f failure) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return l.c.reportFailure(f)
}
