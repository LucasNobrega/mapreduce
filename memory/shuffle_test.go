package memory

import (
	"testing"

	"github.com/LucasNobrega/mapreduce"
	"github.com/LucasNobrega/mapreduce/plugtest"
)

func TestShuffle(t *testing.T) {
	plugtest.TestShuffle(t, newShuffleForTest)
}

func TestShuffleIsDurable(t *testing.T) {
	// The data lives in the process, not in a worker, so a worker goroutine
	// dying doesn't lose it.
	if !NewShuffle().Durable() {
		t.Fatal("Shuffle.Durable() = false, want true")
	}
}

func newShuffleForTest(*testing.T) mapreduce.Shuffle {
	return NewShuffle()
}
