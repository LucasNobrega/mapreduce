package mapreduce

import (
	"errors"
	"fmt"
	"iter"
	"slices"
	"strconv"
	"sync"
)

// In-memory implementations of Input, Shuffle and Output. Everything lives in
// the process, so they suit tests and jobs that run in a single process.

// ---- MemoryInput ----

// MemoryInput is an Input whose splits are given up front.
type MemoryInput struct {
	splits [][]KeyValue
}

// NewMemoryInput returns an Input with one split per slice, in order.
func NewMemoryInput(splits ...[]KeyValue) *MemoryInput {
	in := &MemoryInput{}
	for _, split := range splits {
		in.splits = append(in.splits, slices.Clone(split))
	}
	return in
}

// Splits names the splits by their index: "0", "1", ...
func (in *MemoryInput) Splits() ([]string, error) {
	names := make([]string, len(in.splits))
	for i := range in.splits {
		names[i] = strconv.Itoa(i)
	}
	return names, nil
}

func (in *MemoryInput) Read(split string) iter.Seq2[KeyValue, error] {
	i, err := strconv.Atoi(split)
	if err != nil || i < 0 || i >= len(in.splits) {
		return yieldError(fmt.Errorf("memory input: unknown split %q", split))
	}
	return yieldRecords(in.splits[i])
}

// ---- MemoryShuffle ----

// MemoryShuffle is a Shuffle that keeps map output in memory. It is durable:
// the data belongs to the process, not to the worker goroutine that wrote it.
type MemoryShuffle struct {
	mu        sync.Mutex
	committed map[string]partitions // location -> committed output
}

// partitions holds the records of one map task attempt, by partition number.
type partitions map[int][]KeyValue

func NewMemoryShuffle() *MemoryShuffle {
	return &MemoryShuffle{committed: make(map[string]partitions)}
}

func (s *MemoryShuffle) Create(mapTask, attempt int) (ShuffleWriter, error) {
	return &memoryShuffleWriter{
		shuffle:  s,
		location: fmt.Sprintf("map-%d-attempt-%d", mapTask, attempt),
		pending:  make(partitions),
	}, nil
}

func (s *MemoryShuffle) Read(location string, partition int) iter.Seq2[KeyValue, error] {
	s.mu.Lock()
	output, ok := s.committed[location]
	s.mu.Unlock()

	if !ok {
		return yieldError(fmt.Errorf("memory shuffle: unknown location %q", location))
	}
	return yieldRecords(output[partition]) // committed data is never modified, so no copy is needed
}

func (s *MemoryShuffle) Durable() bool { return true }

func (s *MemoryShuffle) publish(location string, output partitions) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.committed[location] = output
}

// memoryShuffleWriter buffers one attempt's output until Commit publishes it.
type memoryShuffleWriter struct {
	shuffle  *MemoryShuffle
	location string
	pending  partitions
	state    writerState
}

func (w *memoryShuffleWriter) Write(partition int, kv KeyValue) error {
	if err := w.state.checkOpen(); err != nil {
		return err
	}
	w.pending[partition] = append(w.pending[partition], kv)
	return nil
}

func (w *memoryShuffleWriter) Commit() (string, error) {
	if err := w.state.checkOpen(); err != nil {
		return "", err
	}
	w.shuffle.publish(w.location, w.pending)
	w.state = committed
	return w.location, nil
}

func (w *memoryShuffleWriter) Abort() error {
	if w.state == open {
		w.pending = nil
		w.state = aborted
	}
	return nil
}

// ---- MemoryOutput ----

// MemoryOutput is an Output that keeps results in memory, readable with Result.
type MemoryOutput struct {
	mu        sync.Mutex
	committed map[int][]KeyValue // reduce task -> committed results
}

func NewMemoryOutput() *MemoryOutput {
	return &MemoryOutput{committed: make(map[int][]KeyValue)}
}

func (o *MemoryOutput) Create(reduceTask, attempt int) (OutputWriter, error) {
	return &memoryOutputWriter{output: o, reduceTask: reduceTask}, nil
}

// Result returns the committed results of a reduce task, and false if no
// attempt of it has committed.
func (o *MemoryOutput) Result(reduceTask int) ([]KeyValue, bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	kvs, ok := o.committed[reduceTask]
	return slices.Clone(kvs), ok
}

// publish replaces, never appends: a second committed attempt leaves one copy.
func (o *MemoryOutput) publish(reduceTask int, kvs []KeyValue) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.committed[reduceTask] = kvs
}

// memoryOutputWriter buffers one attempt's results until Commit publishes them.
type memoryOutputWriter struct {
	output     *MemoryOutput
	reduceTask int
	pending    []KeyValue
	state      writerState
}

func (w *memoryOutputWriter) Write(kv KeyValue) error {
	if err := w.state.checkOpen(); err != nil {
		return err
	}
	w.pending = append(w.pending, kv)
	return nil
}

func (w *memoryOutputWriter) Commit() error {
	if err := w.state.checkOpen(); err != nil {
		return err
	}
	w.output.publish(w.reduceTask, w.pending)
	w.state = committed
	return nil
}

func (w *memoryOutputWriter) Abort() error {
	if w.state == open {
		w.pending = nil
		w.state = aborted
	}
	return nil
}

// ---- Helpers ----

// writerState is where a writer is in its life: open -> committed or aborted.
type writerState int

const (
	open writerState = iota
	committed
	aborted
)

var errWriterClosed = errors.New("mapreduce: writer already committed or aborted")

func (s writerState) checkOpen() error {
	if s != open {
		return errWriterClosed
	}
	return nil
}

// yieldRecords yields kvs in order, and stops as soon as the caller does.
func yieldRecords(kvs []KeyValue) iter.Seq2[KeyValue, error] {
	return func(yield func(KeyValue, error) bool) {
		for _, kv := range kvs {
			if !yield(kv, nil) {
				return
			}
		}
	}
}

// yieldError yields err once.
func yieldError(err error) iter.Seq2[KeyValue, error] {
	return func(yield func(KeyValue, error) bool) {
		yield(KeyValue{}, err)
	}
}
