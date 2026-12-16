package mapreduce

import (
	"errors"
	"fmt"
	"sync"
	"time"
)

// The coordinator hands out map and reduce tasks to workers, hands a task out
// again when its worker goes quiet, and records where each map task's output
// was committed. Workers pull work: they ask for a task, run it, and report it.

// taskKind says what an assignment asks a worker to do.
type taskKind int

const (
	mapTask taskKind = iota + 1 // zero stays invalid, so an empty assignment is never mistaken for work
	reduceTask
	waitTask // nothing is free right now: ask again soon
	exitTask // the job is finished
)

func (k taskKind) String() string {
	switch k {
	case mapTask:
		return "map"
	case reduceTask:
		return "reduce"
	case waitTask:
		return "wait"
	case exitTask:
		return "exit"
	}
	return fmt.Sprintf("taskKind(%d)", int(k))
}

// assignment is the coordinator's answer to a worker asking for work.
type assignment struct {
	Kind    taskKind
	Task    int
	Attempt int

	Split   string // map: the input split to read
	NReduce int    // map: how many partitions to write

	Locations []string // reduce: where each map task's output was committed, by map task
}

// completion is a worker's report that one attempt of a task has finished.
type completion struct {
	Kind     taskKind
	Task     int
	Attempt  int
	Location string // map: where the attempt's output was committed
}

type coordinator struct {
	mu          sync.Mutex
	mapTasks    []task
	reduceTasks []task
	timeout     time.Duration // a running attempt older than this is handed out again
	finished    chan struct{} // closed once every reduce task has completed
}

// task is the coordinator's record of one map or reduce task.
type task struct {
	state    taskState
	started  time.Time // when the current attempt was handed out
	attempts int       // attempts handed out so far, which is also the next attempt number
	split    string    // map tasks: the input split
	location string    // map tasks: where the winning attempt's output lives
}

// taskState is where a task is in its life: idle -> running -> completed.
// A running task whose attempt times out can be handed out again.
type taskState int

const (
	idle taskState = iota
	running
	completed
)

func newCoordinator(splits []string, nReduce int, timeout time.Duration) (*coordinator, error) {
	if nReduce < 1 {
		return nil, fmt.Errorf("coordinator: need at least 1 reduce task, got %d", nReduce)
	}
	if timeout <= 0 {
		// Every running task would count as timed out at once, so all workers would pile onto the same task.
		return nil, fmt.Errorf("coordinator: task timeout must be positive, got %v", timeout)
	}
	c := &coordinator{
		mapTasks:    make([]task, len(splits)),
		reduceTasks: make([]task, nReduce),
		timeout:     timeout,
		finished:    make(chan struct{}),
	}
	for i, split := range splits {
		c.mapTasks[i].split = split
	}
	return c, nil
}

// requestTask gives the calling worker its next task: map tasks first, reduce
// tasks once every map has completed, then exit. When every unfinished task of
// the current phase is already running, the worker is told to wait.
func (c *coordinator) requestTask() assignment {
	c.mu.Lock()
	defer c.mu.Unlock()

	switch {
	case !allCompleted(c.mapTasks): // a reducer needs the output of every map task
		return c.startNext(mapTask, c.mapTasks)
	case !allCompleted(c.reduceTasks):
		return c.startNext(reduceTask, c.reduceTasks)
	default:
		return assignment{Kind: exitTask}
	}
}

// reportCompletion records that one attempt of a task has finished. The first
// completion of a task wins and fixes its output location; later completions
// are ignored. A report that no assignment could have produced is an error.
func (c *coordinator) reportCompletion(done completion) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	t, err := c.taskFor(done)
	if err != nil {
		return err
	}
	if t.state == completed {
		return nil // another attempt got there first
	}

	t.state = completed
	t.location = done.Location
	if done.Kind == reduceTask && allCompleted(c.reduceTasks) {
		close(c.finished) // runs once: only the last reduce to complete gets here
	}
	return nil
}

// done returns a channel that is closed when the whole job has finished.
func (c *coordinator) done() <-chan struct{} {
	return c.finished
}

// ---- Helpers: the caller holds c.mu ----

// startNext starts a new attempt of the first task that is idle or whose
// attempt timed out. If there is none, the worker has to wait.
func (c *coordinator) startNext(kind taskKind, tasks []task) assignment {
	i, ok := c.firstAvailable(tasks)
	if !ok {
		return assignment{Kind: waitTask}
	}
	attempt := startAttempt(&tasks[i])
	return c.describe(kind, i, attempt)
}

func (c *coordinator) firstAvailable(tasks []task) (int, bool) {
	for i := range tasks {
		if tasks[i].state == idle || c.timedOut(&tasks[i]) {
			return i, true
		}
	}
	return 0, false
}

// timedOut reports whether t's current attempt has run for longer than the
// timeout. time.Since uses the monotonic clock, so wall-clock jumps don't count.
func (c *coordinator) timedOut(t *task) bool {
	return t.state == running && time.Since(t.started) > c.timeout
}

// startAttempt marks t as running under a fresh attempt number, and returns it.
func startAttempt(t *task) int {
	attempt := t.attempts
	t.attempts++
	t.state = running
	t.started = time.Now()
	return attempt
}

// describe builds the assignment for one attempt of a task.
func (c *coordinator) describe(kind taskKind, i, attempt int) assignment {
	a := assignment{Kind: kind, Task: i, Attempt: attempt}
	switch kind {
	case mapTask:
		a.Split = c.mapTasks[i].split
		a.NReduce = len(c.reduceTasks)
	case reduceTask:
		a.Locations = c.mapLocations()
	}
	return a
}

// mapLocations lists where each map task's output lives, by map task number.
func (c *coordinator) mapLocations() []string {
	locations := make([]string, len(c.mapTasks))
	for i := range c.mapTasks {
		locations[i] = c.mapTasks[i].location
	}
	return locations
}

// taskFor returns the task a completion refers to, or an error if the report
// could not have come from an assignment this coordinator handed out.
func (c *coordinator) taskFor(done completion) (*task, error) {
	tasks, err := c.tasksOf(done)
	if err != nil {
		return nil, err
	}
	if done.Task < 0 || done.Task >= len(tasks) {
		return nil, fmt.Errorf("coordinator: %v task %d does not exist", done.Kind, done.Task)
	}
	t := &tasks[done.Task]
	if done.Attempt < 0 || done.Attempt >= t.attempts {
		return nil, fmt.Errorf("coordinator: attempt %d of %v task %d was never handed out", done.Attempt, done.Kind, done.Task)
	}
	return t, nil
}

// tasksOf returns the tasks of the completion's kind.
func (c *coordinator) tasksOf(done completion) ([]task, error) {
	switch done.Kind {
	case mapTask:
		if done.Location == "" {
			return nil, errors.New("coordinator: map completion without an output location")
		}
		return c.mapTasks, nil
	case reduceTask:
		return c.reduceTasks, nil
	}
	return nil, fmt.Errorf("coordinator: completion of a %v task", done.Kind)
}

func allCompleted(tasks []task) bool {
	for i := range tasks {
		if tasks[i].state != completed {
			return false
		}
	}
	return true
}
