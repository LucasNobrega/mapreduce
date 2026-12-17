package fault_test

import "github.com/LucasNobrega/mapreduce"

// recordingOutput is an Output that is also its own writer, and counts the
// calls that reach it.
type recordingOutput struct {
	creates, writes, commits, aborts int
}

func (o *recordingOutput) Create(reduceTask, attempt int) (mapreduce.OutputWriter, error) {
	o.creates++
	return o, nil
}

func (o *recordingOutput) Write(kv mapreduce.KeyValue) error {
	o.writes++
	return nil
}

func (o *recordingOutput) Commit() error {
	o.commits++
	return nil
}

func (o *recordingOutput) Abort() error {
	o.aborts++
	return nil
}
