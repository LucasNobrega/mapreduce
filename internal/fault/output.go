package fault

import "github.com/LucasNobrega/mapreduce"

// Output wraps a worker's output. Writes can fail or kill the worker.
func (f *Injector) Output(o mapreduce.Output) mapreduce.Output {
	return output{f: f, next: o}
}

type output struct {
	f    *Injector
	next mapreduce.Output
}

func (o output) Create(reduceTask, attempt int) (mapreduce.OutputWriter, error) {
	if err := o.f.alive(); err != nil {
		return nil, err
	}
	w, err := o.next.Create(reduceTask, attempt)
	if err != nil {
		return nil, err
	}
	return outputWriter{f: o.f, next: w}, nil
}
