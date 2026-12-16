package worker

import "github.com/LucasNobrega/mapreduce"

// brokenOutput is an Output whose writers fail on every write.
type brokenOutput struct{}

func (brokenOutput) Create(reduceTask, attempt int) (mapreduce.OutputWriter, error) {
	return brokenWriter{}, nil
}
