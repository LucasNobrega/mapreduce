package merge

import "github.com/LucasNobrega/mapreduce"

// failingStream yields its records, then err if it is set.
type failingStream struct {
	records []mapreduce.KeyValue
	err     error
}

func (s failingStream) all(yield func(mapreduce.KeyValue, error) bool) {
	for _, kv := range s.records {
		if !yield(kv, nil) {
			return
		}
	}
	if s.err != nil {
		yield(mapreduce.KeyValue{}, s.err)
	}
}
