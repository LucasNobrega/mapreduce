// Package coordinator hands out map and reduce tasks to workers, hands a task
// out again when its worker goes quiet or reports it failed, and records where
// each map task's output was committed. Workers pull work: they ask for a
// task, run it, and report how it went.
package coordinator

import (
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"
)

type Coordinator struct {
	mu          sync.Mutex
	mapTasks    []task
	reduceTasks []task
	timeout     time.Duration
	maxAttempts int
	finished    chan struct{} // closed when the job ends: every reduce task completed, or one task failed too often
	jobErr      error         // why the job failed; nil while running and after success
	jobID       string        // random, so that calls meant for another job can be told apart
	logger      *slog.Logger
	toLog       []logRecord // noted under mu, written once mu is released
}

// New returns a coordinator with one map task per split and nReduce reduce tasks.
func New(splits []string, nReduce int, opts Options) (*Coordinator, error) {
	if nReduce < 1 {
		return nil, fmt.Errorf("coordinator: need at least 1 reduce task, got %d", nReduce)
	}
	if opts.TaskTimeout < 0 || opts.MaxAttempts < 0 {
		return nil, fmt.Errorf("coordinator: options must not be negative, got %+v", opts)
	}
	c := &Coordinator{
		mapTasks:    make([]task, len(splits)),
		reduceTasks: make([]task, nReduce),
		timeout:     orDefault(opts.TaskTimeout, defaultTaskTimeout),
		maxAttempts: orDefault(opts.MaxAttempts, defaultMaxAttempts),
		finished:    make(chan struct{}),
		jobID:       rand.Text(),
	}
	c.logger = orDiscard(opts.Logger).With("job", c.jobID)
	for i, split := range splits {
		c.mapTasks[i].split = split
	}
	c.logger.Info("job started", "maps", len(splits), "reduces", nReduce)
	return c, nil
}

// RequestTask gives the calling worker its next task: map tasks first, reduce
// tasks once every map has completed, and exit once the job has ended. When
// every unfinished task of the current phase is already running, the worker is
// told to wait. worker names the caller in the log.
func (c *Coordinator) RequestTask(worker string) Assignment {
	c.mu.Lock()
	defer c.unlockAndLog()

	switch {
	case c.jobOver():
		return Assignment{Kind: ExitTask}
	case !allCompleted(c.mapTasks): // a reducer needs the output of every map task
		return c.startNext(MapTask, c.mapTasks, worker)
	default:
		return c.startNext(ReduceTask, c.reduceTasks, worker)
	}
}

// ReportCompletion records that one attempt of a task has finished. The first
// completion of a task wins and fixes its output location; later completions
// are ignored. A report that no assignment could have produced is an error.
func (c *Coordinator) ReportCompletion(done Completion) error {
	c.mu.Lock()
	defer c.unlockAndLog()

	if done.Kind == MapTask && done.Location == "" {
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
	c.note(slog.LevelDebug, "task completed", taskAttrs(done.Kind, done.Task, done.Attempt, done.Worker)...)
	switch {
	case done.Kind == MapTask && allCompleted(c.mapTasks):
		c.note(slog.LevelInfo, "map phase done")
	case done.Kind == ReduceTask && allCompleted(c.reduceTasks):
		c.endJob(nil)
	}
	return nil
}

// ReportFailure records that one attempt of a task has failed. Only the
// attempt currently running counts: the task is then handed out again at once,
// and a task that fails maxAttempts times fails the whole job. Every other
// failure is ignored: a copy of one already counted, one from an attempt that
// timed out and was replaced, or one that arrives after the task completed or
// the job ended. A report that no assignment could have produced is an error.
func (c *Coordinator) ReportFailure(f Failure) error {
	c.mu.Lock()
	defer c.unlockAndLog()

	t, err := c.taskFor(f.Kind, f.Task, f.Attempt)
	if err != nil {
		return err
	}
	if c.jobOver() || t.state != running || !isCurrentAttempt(t, f.Attempt) {
		return nil
	}

	t.failures++
	c.note(slog.LevelWarn, "attempt failed", append(taskAttrs(f.Kind, f.Task, f.Attempt, f.Worker), "error", f.Err, "failures", t.failures)...)
	if t.failures >= c.maxAttempts {
		c.endJob(fmt.Errorf("mapreduce: %v task %d failed %d times, last error: %s", f.Kind, f.Task, t.failures, f.Err))
		return nil
	}
	t.state = idle // no point waiting for the timeout: nobody is working on it
	return nil
}

// Done returns a channel that is closed when the job has ended, either because
// every task completed or because one failed too often. Err says which.
func (c *Coordinator) Done() <-chan struct{} {
	return c.finished
}

// JobID identifies this job: a random string, different for every coordinator.
func (c *Coordinator) JobID() string {
	return c.jobID
}

// Err returns nil while the job runs and after it succeeds, and the reason once it has failed.
func (c *Coordinator) Err() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.jobErr
}
