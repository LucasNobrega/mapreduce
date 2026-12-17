package chaos_test

import (
	"fmt"
	"strings"

	"github.com/LucasNobrega/mapreduce"
	"github.com/LucasNobrega/mapreduce/memory"
)

type memorySink struct {
	shuffle *memory.Shuffle
	output  *memory.Output
}

func newMemorySink() memorySink {
	return memorySink{shuffle: memory.NewShuffle(), output: memory.NewOutput()}
}

func (s memorySink) plugins() (mapreduce.Shuffle, mapreduce.Output) {
	return s.shuffle, s.output
}

// results writes each reduce task's records as key<TAB>value lines, as the
// file Output would.
func (s memorySink) results(reduces int) ([][]byte, error) {
	results := make([][]byte, reduces)
	for r := range reduces {
		kvs, ok := s.output.Result(r)
		if !ok {
			return nil, fmt.Errorf("reduce task %d committed nothing", r)
		}
		var b strings.Builder
		for _, kv := range kvs {
			b.WriteString(kv.Key + "\t" + kv.Value + "\n")
		}
		results[r] = []byte(b.String())
	}
	return results, nil
}

func (s memorySink) cleanUp(int) error {
	return nil
}
