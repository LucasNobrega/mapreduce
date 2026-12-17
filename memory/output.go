package memory

import (
	"slices"
	"sync"

	"github.com/LucasNobrega/mapreduce"
)

// Output is a mapreduce.Output that keeps results in memory, readable with Result.
type Output struct {
	mu        sync.Mutex
	committed map[int][]mapreduce.KeyValue // reduce task -> committed results
}

// NewOutput returns an Output with nothing committed.
func NewOutput() *Output {
	return &Output{committed: make(map[int][]mapreduce.KeyValue)}
}

// Create opens a writer for one attempt of a reduce task. If a second attempt
// of the same task commits, its results replace the first's, so Result holds
// one copy.
func (o *Output) Create(reduceTask, attempt int) (mapreduce.OutputWriter, error) {
	return &outputWriter{output: o, reduceTask: reduceTask}, nil
}

// Result returns the committed results of a reduce task, and false if no
// attempt of it has committed.
func (o *Output) Result(reduceTask int) ([]mapreduce.KeyValue, bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	kvs, ok := o.committed[reduceTask]
	return slices.Clone(kvs), ok
}

// publish replaces, never appends: a second committed attempt leaves one copy.
func (o *Output) publish(reduceTask int, kvs []mapreduce.KeyValue) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.committed[reduceTask] = kvs
}
