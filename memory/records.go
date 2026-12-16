package memory

import (
	"iter"

	"github.com/LucasNobrega/mapreduce"
)

// yieldRecords yields kvs in order, and stops as soon as the caller does.
func yieldRecords(kvs []mapreduce.KeyValue) iter.Seq2[mapreduce.KeyValue, error] {
	return func(yield func(mapreduce.KeyValue, error) bool) {
		for _, kv := range kvs {
			if !yield(kv, nil) {
				return
			}
		}
	}
}

// yieldError yields err once.
func yieldError(err error) iter.Seq2[mapreduce.KeyValue, error] {
	return func(yield func(mapreduce.KeyValue, error) bool) {
		yield(mapreduce.KeyValue{}, err)
	}
}
