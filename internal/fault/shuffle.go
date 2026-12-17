package fault

import (
	"fmt"
	"iter"

	"github.com/LucasNobrega/mapreduce"
)

// Shuffle wraps a worker's shuffle. Writes can fail or kill the worker, and a
// read can turn into an error partway.
func (f *Injector) Shuffle(s mapreduce.Shuffle) mapreduce.Shuffle {
	return shuffle{f: f, next: s}
}

type shuffle struct {
	f    *Injector
	next mapreduce.Shuffle
}

func (s shuffle) Create(mapTask, attempt int) (mapreduce.ShuffleWriter, error) {
	if err := s.f.alive(); err != nil {
		return nil, err
	}
	w, err := s.next.Create(mapTask, attempt)
	if err != nil {
		return nil, err
	}
	return shuffleWriter{f: s.f, next: w}, nil
}

func (s shuffle) Read(location string, partition int) iter.Seq2[mapreduce.KeyValue, error] {
	if err := s.f.alive(); err != nil {
		return yieldError(err)
	}
	return s.f.failSomeRecords(s.next.Read(location, partition))
}

func (s shuffle) Durable() bool {
	return s.next.Durable()
}

// failSomeRecords turns each record, with the chance Rates.ReadError, into an
// error that ends the read, as a file cut short would.
func (f *Injector) failSomeRecords(records iter.Seq2[mapreduce.KeyValue, error]) iter.Seq2[mapreduce.KeyValue, error] {
	return func(yield func(mapreduce.KeyValue, error) bool) {
		for kv, err := range records {
			if err == nil && f.happens(f.rates.ReadError) {
				yield(mapreduce.KeyValue{}, fmt.Errorf("%w: read failed", ErrInjected))
				return
			}
			if !yield(kv, err) {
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
