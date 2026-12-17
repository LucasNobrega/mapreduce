package chaos_test

import (
	"fmt"

	"github.com/LucasNobrega/mapreduce"
)

// sink is where one run of a round writes, and how to read back and tidy up
// what it produced.
type sink interface {
	plugins() (mapreduce.Shuffle, mapreduce.Output)

	// results returns each reduce task's output, as bytes.
	results(reduces int) ([][]byte, error)

	// cleanUp does what the owner of the plug-ins does after a job, and checks
	// that only the results are left.
	cleanUp(reduces int) error
}

func partName(reduceTask int) string {
	return fmt.Sprintf("part-%05d", reduceTask)
}
