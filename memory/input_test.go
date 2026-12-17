package memory

import (
	"strconv"
	"testing"

	"github.com/LucasNobrega/mapreduce"
	"github.com/LucasNobrega/mapreduce/plugtest"
)

func TestInput(t *testing.T) {
	plugtest.TestInput(t, newInputForTest)
}

// newInputForTest keys each value by its position in its split.
func newInputForTest(_ *testing.T, splits [][]string) mapreduce.Input {
	records := make([][]mapreduce.KeyValue, len(splits))
	for s, values := range splits {
		for i, v := range values {
			records[s] = append(records[s], mapreduce.KeyValue{Key: strconv.Itoa(i), Value: v})
		}
	}
	return NewInput(records...)
}
