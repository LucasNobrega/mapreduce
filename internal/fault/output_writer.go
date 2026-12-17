package fault

import "github.com/LucasNobrega/mapreduce"

// outputWriter dies with its worker: once the worker is dead, nothing
// reaches the real writer, not even Abort.
type outputWriter struct {
	f    *Injector
	next mapreduce.OutputWriter
}

func (w outputWriter) Write(kv mapreduce.KeyValue) error {
	if err := w.f.beforeWrite(); err != nil {
		return err
	}
	return w.next.Write(kv)
}

func (w outputWriter) Commit() error {
	if err := w.f.alive(); err != nil {
		return err
	}
	return w.next.Commit()
}

func (w outputWriter) Abort() error {
	if err := w.f.alive(); err != nil {
		return err
	}
	return w.next.Abort()
}
