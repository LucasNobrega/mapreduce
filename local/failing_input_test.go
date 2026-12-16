package local_test

import (
	"iter"

	"github.com/LucasNobrega/mapreduce"
)

// failingInput is an Input that cannot list its splits.
type failingInput struct {
	err error
}

func (in failingInput) Splits() ([]string, error) { return nil, in.err }

func (in failingInput) Read(split string) iter.Seq2[mapreduce.KeyValue, error] {
	return func(yield func(mapreduce.KeyValue, error) bool) {}
}
