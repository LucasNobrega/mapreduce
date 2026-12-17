package memory

import (
	"fmt"
	"iter"
	"slices"
	"strconv"

	"github.com/LucasNobrega/mapreduce"
)

// Input is a mapreduce.Input whose splits are given up front.
type Input struct {
	splits [][]mapreduce.KeyValue
}

// NewInput returns an Input with one split per slice, in order.
func NewInput(splits ...[]mapreduce.KeyValue) *Input {
	in := &Input{}
	for _, split := range splits {
		in.splits = append(in.splits, slices.Clone(split))
	}
	return in
}

// Splits names the splits by their index: "0", "1", ...
func (in *Input) Splits() ([]string, error) {
	names := make([]string, len(in.splits))
	for i := range in.splits {
		names[i] = strconv.Itoa(i)
	}
	return names, nil
}

// Read yields a split's records as they were given to NewInput. A split that
// isn't one of Splits' names is an error.
func (in *Input) Read(split string) iter.Seq2[mapreduce.KeyValue, error] {
	i, err := strconv.Atoi(split)
	if err != nil || i < 0 || i >= len(in.splits) {
		return yieldError(fmt.Errorf("memory input: unknown split %q", split))
	}
	return yieldRecords(in.splits[i])
}
