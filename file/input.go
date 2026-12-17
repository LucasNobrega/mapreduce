package file

import (
	"fmt"
	"iter"
	"slices"

	"github.com/LucasNobrega/mapreduce"
)

// Input is a mapreduce.Input over text files, one split per file. A record is
// one line: its key is "<path>:<byte offset of the line>" and its value is the
// line without its "\n" or "\r\n".
type Input struct {
	paths []string
	known map[string]bool
}

// NewInput returns an Input over the given files. A split is a path as given here.
func NewInput(paths ...string) *Input {
	in := &Input{paths: slices.Clone(paths), known: make(map[string]bool)}
	for _, path := range paths {
		in.known[path] = true
	}
	return in
}

// Splits lists the files in the order given to NewInput: one file is one
// split, and so one map task, however big it is.
func (in *Input) Splits() ([]string, error) {
	return slices.Clone(in.paths), nil
}

// Read yields the lines of one of the input's files. A split that isn't one of
// them is an error: splits can come over the network, and the Input must not
// open just any file it is sent.
func (in *Input) Read(split string) iter.Seq2[mapreduce.KeyValue, error] {
	if !in.known[split] {
		return yieldError(fmt.Errorf("file input: %q is not one of the input files", split))
	}
	return readLines(split)
}
