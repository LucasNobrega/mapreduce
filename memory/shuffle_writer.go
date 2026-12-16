package memory

import "github.com/LucasNobrega/mapreduce"

// shuffleWriter buffers one attempt's output until Commit publishes it.
type shuffleWriter struct {
	shuffle  *Shuffle
	location string
	pending  partitions
	state    writerState
}

func (w *shuffleWriter) Write(partition int, kv mapreduce.KeyValue) error {
	if err := w.state.checkOpen(); err != nil {
		return err
	}
	w.pending[partition] = append(w.pending[partition], kv)
	return nil
}

func (w *shuffleWriter) Commit() (string, error) {
	if err := w.state.checkOpen(); err != nil {
		return "", err
	}
	w.shuffle.publish(w.location, w.pending)
	w.state = committed
	return w.location, nil
}

func (w *shuffleWriter) Abort() error {
	if w.state == open {
		w.pending = nil
		w.state = aborted
	}
	return nil
}
