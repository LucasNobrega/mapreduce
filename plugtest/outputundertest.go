package plugtest

import "github.com/LucasNobrega/mapreduce"

// OutputUnderTest pairs an Output with a way to see what it committed, which is
// implementation specific and so not part of the mapreduce.Output interface.
type OutputUnderTest struct {
	Output mapreduce.Output

	// Result returns the committed records of a reduce task, and false if
	// nothing was committed for it.
	Result func(reduceTask int) ([]mapreduce.KeyValue, bool)
}
