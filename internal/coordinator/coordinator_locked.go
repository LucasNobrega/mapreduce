package coordinator

import (
	"fmt"
	"log/slog"
	"time"
)

// The methods in this file read and change the task records: the caller holds c.mu.

// jobOver reports whether the job has ended, successfully or not.
func (c *Coordinator) jobOver() bool {
	select {
	case <-c.finished:
		return true
	default:
		return false
	}
}

// endJob ends the job with err, or with success if err is nil. It is called
// at most once, because every caller checks jobOver first.
func (c *Coordinator) endJob(err error) {
	c.jobErr = err
	close(c.finished)
	if err != nil {
		c.note(slog.LevelError, "job failed", "error", err)
	} else {
		c.note(slog.LevelInfo, "job finished")
	}
}

// startNext starts a new attempt of the first task that is idle or whose
// attempt timed out, for worker. If there is none, the worker has to wait.
func (c *Coordinator) startNext(kind TaskKind, tasks []task, worker string) Assignment {
	i, ok := c.firstAvailable(tasks)
	if !ok {
		return Assignment{Kind: WaitTask}
	}
	t := &tasks[i]
	if t.state == running { // its attempt timed out: name the worker that went quiet
		c.note(slog.LevelWarn, "attempt timed out", taskAttrs(kind, i, t.attempts-1, t.worker)...)
	}
	attempt := startAttempt(t, worker)
	c.note(slog.LevelDebug, "task assigned", taskAttrs(kind, i, attempt, worker)...)
	return c.describe(kind, i, attempt)
}

func (c *Coordinator) firstAvailable(tasks []task) (int, bool) {
	for i := range tasks {
		if tasks[i].state == idle || c.timedOut(&tasks[i]) {
			return i, true
		}
	}
	return 0, false
}

// timedOut reports whether t's current attempt has run for longer than the
// timeout. time.Since uses the monotonic clock, so wall-clock jumps don't count.
func (c *Coordinator) timedOut(t *task) bool {
	return t.state == running && time.Since(t.started) > c.timeout
}

// describe builds the assignment for one attempt of a task.
func (c *Coordinator) describe(kind TaskKind, i, attempt int) Assignment {
	a := Assignment{Kind: kind, Task: i, Attempt: attempt}
	switch kind {
	case MapTask:
		a.Split = c.mapTasks[i].split
		a.NReduce = len(c.reduceTasks)
	case ReduceTask:
		a.Locations = c.mapLocations()
	}
	return a
}

// mapLocations lists where each map task's output lives, by map task number.
func (c *Coordinator) mapLocations() []string {
	locations := make([]string, len(c.mapTasks))
	for i := range c.mapTasks {
		locations[i] = c.mapTasks[i].location
	}
	return locations
}

// taskFor returns the task a report refers to, or an error if the report
// could not have come from an assignment this coordinator handed out.
func (c *Coordinator) taskFor(kind TaskKind, number, attempt int) (*task, error) {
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
func (c *Coordinator) tasksOf(kind TaskKind) ([]task, error) {
	switch kind {
	case MapTask:
		return c.mapTasks, nil
	case ReduceTask:
		return c.reduceTasks, nil
	}
	return nil, fmt.Errorf("coordinator: report about a %v task", kind)
}
