package fault_test

import (
	"iter"

	"github.com/LucasNobrega/mapreduce"
)

// recordingShuffle is a Shuffle that is also its own writer, and counts the
// calls that reach it.
type recordingShuffle struct {
	creates, writes, commits, aborts, reads int
}

func (s *recordingShuffle) Create(mapTask, attempt int) (mapreduce.ShuffleWriter, error) {
	s.creates++
	return s, nil
}

func (s *recordingShuffle) Read(location string, partition int) iter.Seq2[mapreduce.KeyValue, error] {
	s.reads++
	return func(yield func(mapreduce.KeyValue, error) bool) {}
}

func (s *recordingShuffle) Durable() bool { return true }

func (s *recordingShuffle) Write(partition int, kv mapreduce.KeyValue) error {
	s.writes++
	return nil
}

func (s *recordingShuffle) Commit() (string, error) {
	s.commits++
	return "location", nil
}

func (s *recordingShuffle) Abort() error {
	s.aborts++
	return nil
}
