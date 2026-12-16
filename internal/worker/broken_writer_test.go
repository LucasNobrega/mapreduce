package worker

import (
	"errors"

	"github.com/LucasNobrega/mapreduce"
)

// brokenWriter fails every write, but its Commit succeeds.
type brokenWriter struct{}

func (brokenWriter) Write(kv mapreduce.KeyValue) error { return errors.New("disk full") }
func (brokenWriter) Commit() error                     { return nil } // the lost writes must still fail the task
func (brokenWriter) Abort() error                      { return nil }
