package coordinator

import (
	"slices"
	"testing"
	"time"
)

const testTimeout = 10 * time.Second

// testWorker is the worker ID the tests ask for tasks with.
const testWorker = "worker-1"

func newTestCoordinator(t *testing.T, splits []string, nReduce int) *Coordinator {
	t.Helper()
	c, err := New(splits, nReduce, Options{TaskTimeout: testTimeout})
	mustDo(t, err)
	return c
}

// failAttempt reports an Assignment as failed.
func failAttempt(t *testing.T, c *Coordinator, a Assignment, message string) {
	t.Helper()
	mustDo(t, c.ReportFailure(Failure{Kind: a.Kind, Task: a.Task, Attempt: a.Attempt, Err: message}))
}

// completeMap reports a map Assignment as done, with its shuffle location.
func completeMap(t *testing.T, c *Coordinator, a Assignment, location string) {
	t.Helper()
	mustDo(t, c.ReportCompletion(Completion{Kind: a.Kind, Task: a.Task, Attempt: a.Attempt, Location: location}))
}

// completeTask reports a reduce Assignment as done.
func completeTask(t *testing.T, c *Coordinator, a Assignment) {
	t.Helper()
	mustDo(t, c.ReportCompletion(Completion{Kind: a.Kind, Task: a.Task, Attempt: a.Attempt}))
}

// assertAssignment checks kind, task and attempt. For wait and exit only the kind matters.
func assertAssignment(t *testing.T, got Assignment, kind TaskKind, task, attempt int) {
	t.Helper()
	if got.Kind != kind {
		t.Fatalf("got Assignment %+v; want kind %v", got, kind)
	}
	if (kind == MapTask || kind == ReduceTask) && (got.Task != task || got.Attempt != attempt) {
		t.Fatalf("got task %d attempt %d; want task %d attempt %d", got.Task, got.Attempt, task, attempt)
	}
}

func assertLocations(t *testing.T, got, want []string) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Fatalf("locations: got %q, want %q", got, want)
	}
}

func assertDone(t *testing.T, c *Coordinator) {
	t.Helper()
	select {
	case <-c.Done():
	default:
		t.Fatal("done channel is still open; want closed")
	}
}

func assertNotDone(t *testing.T, c *Coordinator) {
	t.Helper()
	select {
	case <-c.Done():
		t.Fatal("done channel is closed before the job finished")
	default:
	}
}

func mustDo(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
