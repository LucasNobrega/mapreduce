package memory

import (
	"fmt"
	"iter"
	"sync"

	"github.com/LucasNobrega/mapreduce"
)

// Shuffle is a mapreduce.Shuffle that keeps map output in memory. It is
// durable: the data belongs to the process, not to the worker goroutine that wrote it.
type Shuffle struct {
	mu        sync.Mutex
	committed map[string]partitions // location -> committed output
}

// partitions holds the records of one map task attempt, by partition number.
type partitions map[int][]mapreduce.KeyValue

// NewShuffle returns a Shuffle with nothing committed.
func NewShuffle() *Shuffle {
	return &Shuffle{committed: make(map[string]partitions)}
}

// Create opens a writer for one attempt of a map task. Each (mapTask, attempt)
// pair commits to a location of its own.
func (s *Shuffle) Create(mapTask, attempt int) (mapreduce.ShuffleWriter, error) {
	return &shuffleWriter{
		shuffle:  s,
		location: fmt.Sprintf("map-%d-attempt-%d", mapTask, attempt),
		pending:  make(partitions),
	}, nil
}

// Read yields one partition of the output committed at location, in the order
// it was written. An unknown location is an error.
func (s *Shuffle) Read(location string, partition int) iter.Seq2[mapreduce.KeyValue, error] {
	s.mu.Lock()
	output, ok := s.committed[location]
	s.mu.Unlock()

	if !ok {
		return yieldError(fmt.Errorf("memory shuffle: unknown location %q", location))
	}
	return yieldRecords(output[partition]) // committed data is never modified, so no copy is needed
}

// Durable is true: committed output lives as long as the process, whatever
// happens to the worker that wrote it.
func (s *Shuffle) Durable() bool { return true }

func (s *Shuffle) publish(location string, output partitions) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.committed[location] = output
}
