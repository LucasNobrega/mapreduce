package memory

import "github.com/LucasNobrega/mapreduce"

// outputWriter buffers one attempt's results until Commit publishes them.
type outputWriter struct {
	output     *Output
	reduceTask int
	pending    []mapreduce.KeyValue
	state      writerState
}

func (w *outputWriter) Write(kv mapreduce.KeyValue) error {
	if err := w.state.checkOpen(); err != nil {
		return err
	}
	w.pending = append(w.pending, kv)
	return nil
}

func (w *outputWriter) Commit() error {
	if err := w.state.checkOpen(); err != nil {
		return err
	}
	w.output.publish(w.reduceTask, w.pending)
	w.state = committed
	return nil
}

func (w *outputWriter) Abort() error {
	if w.state == open {
		w.pending = nil
		w.state = aborted
	}
	return nil
}
