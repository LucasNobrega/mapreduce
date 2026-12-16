package coordinator

import "fmt"

// TaskKind says what an assignment asks a worker to do.
type TaskKind int

const (
	MapTask TaskKind = iota + 1 // zero stays invalid, so an empty assignment is never mistaken for work
	ReduceTask
	WaitTask // nothing is free right now: ask again soon
	ExitTask // the job is over
)

func (k TaskKind) String() string {
	switch k {
	case MapTask:
		return "map"
	case ReduceTask:
		return "reduce"
	case WaitTask:
		return "wait"
	case ExitTask:
		return "exit"
	}
	return fmt.Sprintf("TaskKind(%d)", int(k))
}
