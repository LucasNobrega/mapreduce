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

// failure is a worker's report that one attempt of a task has failed.
type failure struct {
	Kind    taskKind
	Task    int
	Attempt int
	Err     string // a string, because error values don't survive the trip over RPC
}

// completion is a worker's report that one attempt of a task has finished.
type completion struct {
	Kind     taskKind
	Task     int
	Attempt  int
	Location string // map: where the attempt's output was committed
}

// coordinatorOptions tunes the coordinator. The zero value means the defaults.
type coordinatorOptions struct {
	TaskTimeout time.Duration // a running attempt older than this is handed out again (default 10s)
	MaxAttempts int           // failed attempts of one task before the whole job fails (default 4)
}

const (
	defaultTaskTimeout = 10 * time.Second
	defaultMaxAttempts = 4
)

type coordinator struct {
	mu          sync.Mutex
	mapTasks    []task
	reduceTasks []task
	timeout     time.Duration
	maxAttempts int
	finished    chan struct{} // closed when the job ends: every reduce task completed, or one task failed too often
	jobErr      error         // why the job failed; nil while running and after success
}

// task is the coordinator's record of one map or reduce task.
type task struct {
	state    taskState
	started  time.Time // when the current attempt was handed out
	attempts int       // attempts handed out so far, which is also the next attempt number
	failures int       // attempts reported as failed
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

func newCoordinator(splits []string, nReduce int, opts coordinatorOptions) (*coordinator, error) {
	if nReduce < 1 {
		return nil, fmt.Errorf("coordinator: need at least 1 reduce task, got %d", nReduce)
	}
	if opts.TaskTimeout < 0 || opts.MaxAttempts < 0 {
		return nil, fmt.Errorf("coordinator: options must not be negative, got %+v", opts)
	}
	c := &coordinator{
		mapTasks:    make([]task, len(splits)),
		reduceTasks: make([]task, nReduce),
		timeout:     orDefault(opts.TaskTimeout, defaultTaskTimeout),
		maxAttempts: orDefault(opts.MaxAttempts, defaultMaxAttempts),
		finished:    make(chan struct{}),
	}
	for i, split := range splits {
		c.mapTasks[i].split = split
	}
	return c, nil
}

// requestTask gives the calling worker its next task: map tasks first, reduce
// tasks once every map has completed, and exit once the job has ended. When
// every unfinished task of the current phase is already running, the worker is
// told to wait.
func (c *coordinator) requestTask() assignment {
	c.mu.Lock()
	defer c.mu.Unlock()

	switch {
	case c.jobOver():
		return assignment{Kind: exitTask}
	case !allCompleted(c.mapTasks): // a reducer needs the output of every map task
		return c.startNext(mapTask, c.mapTasks)
	default:
		return c.startNext(reduceTask, c.reduceTasks)
	}
}

// reportCompletion records that one attempt of a task has finished. The first
// completion of a task wins and fixes its output location; later completions
// are ignored. A report that no assignment could have produced is an error.
func (c *coordinator) reportCompletion(done completion) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if done.Kind == mapTask && done.Location == "" {
		return errors.New("coordinator: map completion without an output location")
	}
	t, err := c.taskFor(done.Kind, done.Task, done.Attempt)
	if err != nil {
		return err
	}
	if c.jobOver() || t.state == completed {
		return nil // too late: the job has ended, or another attempt got there first
	}

	t.state = completed
	t.location = done.Location
	if done.Kind == reduceTask && allCompleted(c.reduceTasks) {
		c.endJob(nil)
	}
	return nil
}

// reportFailure records that one attempt of a task has failed. If it was the
// task's current attempt, the task is handed out again at once. A task that
// fails maxAttempts times fails the whole job. Failures of a completed task, or
// after the job has ended, are ignored. A report that no assignment could have
// produced is an error.
func (c *coordinator) reportFailure(f failure) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	t, err := c.taskFor(f.Kind, f.Task, f.Attempt)
	if err != nil {
		return err
	}
	if c.jobOver() || t.state == completed {
		return nil
	}

	t.failures++
	if t.failures >= c.maxAttempts {
		c.endJob(fmt.Errorf("mapreduce: %v task %d failed %d times, last error: %s", f.Kind, f.Task, t.failures, f.Err))
		return nil
	}
	if isCurrentAttempt(t, f.Attempt) {
		t.state = idle // no point waiting for the timeout: nobody is working on it
	}
	return nil
}

// done returns a channel that is closed when the job has ended, either because
// every task completed or because one failed too often. err says which.
func (c *coordinator) done() <-chan struct{} {
	return c.finished
}

// err returns nil while the job runs and after it succeeds, and the reason once it has failed.
func (c *coordinator) err() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.jobErr
}

// ---- Helpers: the caller holds c.mu ----

// jobOver reports whether the job has ended, successfully or not.
func (c *coordinator) jobOver() bool {
	select {
	case <-c.finished:
		return true
	default:
		return false
	}
}

// endJob ends the job with err, or with success if err is nil. It is called
// at most once, because every caller checks jobOver first.
func (c *coordinator) endJob(err error) {
	c.jobErr = err
	close(c.finished)
}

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

func isCurrentAttempt(t *task, attempt int) bool {
	return attempt == t.attempts-1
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

// taskFor returns the task a report refers to, or an error if the report
// could not have come from an assignment this coordinator handed out.
func (c *coordinator) taskFor(kind taskKind, number, attempt int) (*task, error) {
	tasks, err := c.tasksOf(kind)
	if err != nil {
		return nil, err
	}
	if number < 0 || number >= len(tasks) {
		return nil, fmt.Errorf("coordinator: %v task %d does not exist", kind, number)
	}
	t := &tasks[number]
	if attempt < 0 || attempt >= t.attempts {
		return nil, fmt.Errorf("coordinator: attempt %d of %v task %d was never handed out", attempt, kind, number)
	}
	return t, nil
}

// tasksOf returns the tasks of one kind.
func (c *coordinator) tasksOf(kind taskKind) ([]task, error) {
	switch kind {
	case mapTask:
		return c.mapTasks, nil
	case reduceTask:
		return c.reduceTasks, nil
	}
	return nil, fmt.Errorf("coordinator: report about a %v task", kind)
}

func allCompleted(tasks []task) bool {
	for i := range tasks {
		if tasks[i].state != completed {
			return false
		}
	}
	return true
}

// orDefault returns v, or def if v is the zero value.
func orDefault[T comparable](v, def T) T {
	var zero T
	if v == zero {
		return def
	}
	return v
}
