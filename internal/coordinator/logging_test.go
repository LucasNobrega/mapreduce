package coordinator

import (
	"context"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"

	"github.com/LucasNobrega/mapreduce/internal/logtest"
)

func TestCoordinatorLogsEachAssignment(t *testing.T) {
	c, logs := newLoggedCoordinator(t, []string{"s0", "s1"}, 1)

	c.RequestTask("w1")
	c.RequestTask("w2")

	assigned := logs.Find(t, "task assigned")
	if len(assigned) != 2 {
		t.Fatalf("%d \"task assigned\" records, want 2", len(assigned))
	}
	logtest.AssertAttrs(t, assigned[1], map[string]any{"level": "DEBUG", "job": c.JobID(), "kind": "map", "task": 1, "attempt": 0, "worker": "w2"})
}

func TestCoordinatorLogsEachCompletion(t *testing.T) {
	c, logs := newLoggedCoordinator(t, []string{"s0"}, 1)
	a := c.RequestTask("w1")

	mustDo(t, c.ReportCompletion(Completion{Kind: a.Kind, Task: a.Task, Attempt: a.Attempt, Location: "loc-0", Worker: "w1"}))

	logtest.AssertAttrs(t, logs.Only(t, "task completed"), map[string]any{"level": "DEBUG", "kind": "map", "task": 0, "attempt": 0, "worker": "w1"})
}

// A timeout names the worker that went quiet, not the one that takes over.
func TestCoordinatorLogsATimeoutWithTheWorkerThatWentQuiet(t *testing.T) {
	synctest.Test(t, coordinatorLogsATimeoutWithTheWorkerThatWentQuiet)
}

func coordinatorLogsATimeoutWithTheWorkerThatWentQuiet(t *testing.T) {
	c, logs := newLoggedCoordinator(t, []string{"s0"}, 1)
	c.RequestTask("quiet")
	time.Sleep(testTimeout + time.Millisecond)

	c.RequestTask("next")

	logtest.AssertAttrs(t, logs.Only(t, "attempt timed out"), map[string]any{"level": "WARN", "kind": "map", "task": 0, "attempt": 0, "worker": "quiet"})
	logtest.AssertAttrs(t, logs.Find(t, "task assigned")[1], map[string]any{"attempt": 1, "worker": "next"})
}

func TestCoordinatorLogsAFailedAttempt(t *testing.T) {
	c, logs := newLoggedCoordinator(t, []string{"s0"}, 1)
	a := c.RequestTask("w1")

	mustDo(t, c.ReportFailure(Failure{Kind: a.Kind, Task: a.Task, Attempt: a.Attempt, Err: "boom", Worker: "w1"}))

	logtest.AssertAttrs(t, logs.Only(t, "attempt failed"), map[string]any{"level": "WARN", "kind": "map", "task": 0, "attempt": 0, "worker": "w1", "error": "boom", "failures": 1})
}

func TestCoordinatorLogsTheJobFromStartToFinish(t *testing.T) {
	c, logs := newLoggedCoordinator(t, []string{"s0", "s1"}, 3)
	completeMap(t, c, c.RequestTask(testWorker), "loc-0")
	completeMap(t, c, c.RequestTask(testWorker), "loc-1")
	for range 3 {
		completeTask(t, c, c.RequestTask(testWorker))
	}

	logtest.AssertAttrs(t, logs.Only(t, "job started"), map[string]any{"level": "INFO", "job": c.JobID(), "maps": 2, "reduces": 3})
	logtest.AssertAttrs(t, logs.Only(t, "map phase done"), map[string]any{"level": "INFO"})
	logtest.AssertAttrs(t, logs.Only(t, "job finished"), map[string]any{"level": "INFO"})
}

func TestCoordinatorLogsAFailedJob(t *testing.T) {
	logger, logs := logtest.New()
	c, err := New([]string{"s0"}, 1, Options{TaskTimeout: testTimeout, MaxAttempts: 1, Logger: logger})
	mustDo(t, err)

	failAttempt(t, c, c.RequestTask(testWorker), "boom")

	record := logs.Only(t, "job failed")
	logtest.AssertAttrs(t, record, map[string]any{"level": "ERROR"})
	if record["error"] == nil {
		t.Fatalf("the job failure has no error attribute: %v", record)
	}
}

// A log handler that is slow, or that calls back into the coordinator, must
// not hold up other calls: records are written once the lock is released.
func TestCoordinatorDoesNotLogWhileHoldingItsLock(t *testing.T) {
	handler := &callbackHandler{}
	c, err := New([]string{"s0"}, 1, Options{TaskTimeout: testTimeout, Logger: slog.New(handler)})
	mustDo(t, err)
	handler.onRecord = c.Err // takes the coordinator's lock

	done := make(chan struct{})
	go requestThenClose(c, done)

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("RequestTask is stuck: the coordinator logged while holding its lock")
	}
}

func requestThenClose(c *Coordinator, done chan<- struct{}) {
	c.RequestTask(testWorker)
	close(done)
}

func newLoggedCoordinator(t *testing.T, splits []string, nReduce int) (*Coordinator, *logtest.Buffer) {
	t.Helper()
	logger, logs := logtest.New()
	c, err := New(splits, nReduce, Options{TaskTimeout: testTimeout, Logger: logger})
	mustDo(t, err)
	return c, logs
}

// callbackHandler calls onRecord for every record it handles.
type callbackHandler struct {
	onRecord func() error
}

func (h *callbackHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h *callbackHandler) Handle(context.Context, slog.Record) error {
	if h.onRecord != nil {
		return h.onRecord()
	}
	return nil
}

func (h *callbackHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *callbackHandler) WithGroup(string) slog.Handler      { return h }
