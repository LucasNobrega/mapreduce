package file

import (
	"fmt"
	"strconv"
	"strings"
)

// attemptDirName names the directory of one map attempt's output. It is also
// the attempt's location.
func attemptDirName(mapTask, attempt int) string {
	return fmt.Sprintf("map-%d-%d", mapTask, attempt)
}

// isAttemptDirName reports whether location is a name attemptDirName could
// have made, so that a location can't lead outside the shuffle's directory.
func isAttemptDirName(location string) bool {
	numbers, ok := strings.CutPrefix(location, "map-")
	if !ok {
		return false
	}
	mapTask, attempt, ok := strings.Cut(numbers, "-")
	if !ok {
		return false
	}
	m, err1 := strconv.Atoi(mapTask)
	a, err2 := strconv.Atoi(attempt)
	return err1 == nil && err2 == nil && attemptDirName(m, a) == location
}

// partitionFileName names one partition's file inside an attempt's directory.
func partitionFileName(partition int) string {
	return fmt.Sprintf("part-%d", partition)
}

// resultFileName names one reduce task's results in the output directory.
func resultFileName(reduceTask int) string {
	return fmt.Sprintf("part-%05d", reduceTask)
}
