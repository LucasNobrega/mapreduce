package fault

import "github.com/LucasNobrega/mapreduce"

// shuffleWriter dies with its worker: once the worker is dead, nothing
// reaches the real writer, not even Abort.
type shuffleWriter struct {
	f    *Injector
	next mapreduce.ShuffleWriter
}

func (w shuffleWriter) Write(partition int, kv mapreduce.KeyValue) error {
	if err := w.f.beforeWrite(); err != nil {
		return err
	}
	return w.next.Write(partition, kv)
}

func (w shuffleWriter) Commit() (string, error) {
	if err := w.f.alive(); err != nil {
		return "", err
	}
	return w.next.Commit()
}

func (w shuffleWriter) Abort() error {
	if err := w.f.alive(); err != nil {
		return err
	}
	return w.next.Abort()
}
