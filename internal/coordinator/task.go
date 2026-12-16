package coordinator

import "time"

// task is the coordinator's record of one map or reduce task.
type task struct {
	state    taskState
	started  time.Time // when the current attempt was handed out
	attempts int       // attempts handed out so far, which is also the next attempt number
	failures int       // attempts that failed while they were the one running
	split    string    // map tasks: the input split
	location string    // map tasks: where the winning attempt's output lives
	worker   string    // who runs the current attempt
}

// taskState is where a task is in its life: idle -> running -> completed.
// A running task whose attempt times out can be handed out again.
type taskState int

const (
	idle taskState = iota
	running
	completed
)

// startAttempt marks t as running under a fresh attempt number for worker,
// and returns the attempt number.
func startAttempt(t *task, worker string) int {
	attempt := t.attempts
	t.attempts++
	t.state = running
	t.started = time.Now()
	t.worker = worker
	return attempt
}

func isCurrentAttempt(t *task, attempt int) bool {
	return attempt == t.attempts-1
}

func allCompleted(tasks []task) bool {
	for i := range tasks {
		if tasks[i].state != completed {
			return false
		}
	}
	return true
}
