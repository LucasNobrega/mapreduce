package mapreduce

import (
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

const testTimeout = 10 * time.Second

// ---- Handing out tasks ----

func TestCoordinatorHandsOutEachMapTaskOnce(t *testing.T) {
	c := newTestCoordinator(t, []string{"s0", "s1", "s2"}, 4)

	for i, split := range []string{"s0", "s1", "s2"} {
		a := c.requestTask()
		assertAssignment(t, a, mapTask, i, 0)
		if a.Split != split || a.NReduce != 4 {
			t.Fatalf("map %d: got split %q, NReduce %d; want %q, 4", i, a.Split, a.NReduce, split)
		}
	}
}

func TestCoordinatorWaitsWhileMapsRun(t *testing.T) {
	c := newTestCoordinator(t, []string{"s0"}, 2)
	c.requestTask() // map 0, still running

	assertAssignment(t, c.requestTask(), waitTask, 0, 0)
}

func TestCoordinatorStartsReducesOnlyAfterAllMaps(t *testing.T) {
	c := newTestCoordinator(t, []string{"s0", "s1"}, 3)
	completeMap(t, c, c.requestTask(), "loc-0")
	c.requestTask() // map 1, still running

	assertAssignment(t, c.requestTask(), waitTask, 0, 0)
}

func TestCoordinatorGivesEachReduceEveryMapLocation(t *testing.T) {
	c := newTestCoordinator(t, []string{"s0", "s1"}, 3)
	completeMap(t, c, c.requestTask(), "loc-0")
	completeMap(t, c, c.requestTask(), "loc-1")

	for y := range 3 {
		a := c.requestTask()
		assertAssignment(t, a, reduceTask, y, 0)
		assertLocations(t, a.Locations, []string{"loc-0", "loc-1"})
	}
}

func TestCoordinatorWaitsWhileReducesRun(t *testing.T) {
	c := newTestCoordinator(t, []string{"s0"}, 1)
	completeMap(t, c, c.requestTask(), "loc-0")
	c.requestTask() // reduce 0, still running

	assertAssignment(t, c.requestTask(), waitTask, 0, 0)
}

func TestCoordinatorWithNoInputStillRunsReduces(t *testing.T) {
	c := newTestCoordinator(t, nil, 2)

	for y := range 2 {
		a := c.requestTask()
		assertAssignment(t, a, reduceTask, y, 0)
		assertLocations(t, a.Locations, nil)
	}
}

func TestNewCoordinatorRejectsZeroReduceTasks(t *testing.T) {
	if _, err := newCoordinator([]string{"s0"}, 0, coordinatorOptions{}); err == nil {
		t.Fatal("newCoordinator with 0 reduce tasks: got no error")
	}
}

func TestNewCoordinatorRejectsNegativeOptions(t *testing.T) {
	for _, opts := range []coordinatorOptions{
		{TaskTimeout: -time.Second},
		{MaxAttempts: -1},
	} {
		if _, err := newCoordinator([]string{"s0"}, 1, opts); err == nil {
			t.Fatalf("newCoordinator with %+v: got no error", opts)
		}
	}
}

func TestCoordinatorDefaultTimeoutIsTenSeconds(t *testing.T) {
	synctest.Test(t, coordinatorDefaultTimeoutIsTenSeconds)
}

func coordinatorDefaultTimeoutIsTenSeconds(t *testing.T) {
	c, err := newCoordinator([]string{"s0"}, 1, coordinatorOptions{}) // zero value: defaults
	mustDo(t, err)
	c.requestTask()

	time.Sleep(10*time.Second - time.Millisecond)
	assertAssignment(t, c.requestTask(), waitTask, 0, 0)

	time.Sleep(2 * time.Millisecond)
	assertAssignment(t, c.requestTask(), mapTask, 0, 1)
}

// ---- Finishing ----

func TestCoordinatorSignalsDoneAndExitsWhenAllReducesComplete(t *testing.T) {
	c := newTestCoordinator(t, []string{"s0"}, 2)
	completeMap(t, c, c.requestTask(), "loc-0")
	completeTask(t, c, c.requestTask())
	lastReduce := c.requestTask()

	assertNotDone(t, c)
	completeTask(t, c, lastReduce)
	assertDone(t, c)

	assertAssignment(t, c.requestTask(), exitTask, 0, 0)
}

func TestCoordinatorToleratesCompletionsAfterDone(t *testing.T) {
	c := newTestCoordinator(t, []string{"s0"}, 1)
	completeMap(t, c, c.requestTask(), "loc-0")
	reduce := c.requestTask()
	completeTask(t, c, reduce)

	// A duplicate report must not close the done channel a second time (that panics).
	completeTask(t, c, reduce)
	assertDone(t, c)
}

// ---- Timeouts (fake time via synctest) ----

func TestCoordinatorReassignsTaskAfterTimeout(t *testing.T) {
	synctest.Test(t, coordinatorReassignsTaskAfterTimeout)
}

func coordinatorReassignsTaskAfterTimeout(t *testing.T) {
	c := newTestCoordinator(t, []string{"s0"}, 1)
	c.requestTask() // attempt 0, its worker goes quiet

	time.Sleep(testTimeout + time.Millisecond)

	a := c.requestTask()
	assertAssignment(t, a, mapTask, 0, 1)
	if a.Split != "s0" {
		t.Fatalf("reassigned map has split %q, want %q", a.Split, "s0")
	}
}

func TestCoordinatorDoesNotReassignBeforeTimeout(t *testing.T) {
	synctest.Test(t, coordinatorDoesNotReassignBeforeTimeout)
}

func coordinatorDoesNotReassignBeforeTimeout(t *testing.T) {
	c := newTestCoordinator(t, []string{"s0"}, 1)
	c.requestTask()

	time.Sleep(testTimeout - time.Millisecond)

	assertAssignment(t, c.requestTask(), waitTask, 0, 0)
}

func TestCoordinatorReassignsTimedOutReduce(t *testing.T) {
	synctest.Test(t, coordinatorReassignsTimedOutReduce)
}

func coordinatorReassignsTimedOutReduce(t *testing.T) {
	c := newTestCoordinator(t, []string{"s0"}, 1)
	completeMap(t, c, c.requestTask(), "loc-0")
	c.requestTask() // reduce 0, attempt 0, its worker goes quiet

	time.Sleep(testTimeout + time.Millisecond)

	a := c.requestTask()
	assertAssignment(t, a, reduceTask, 0, 1)
	assertLocations(t, a.Locations, []string{"loc-0"})
}

// ---- Competing attempts: the first completion wins ----

func TestCoordinatorAcceptsCompletionFromTimedOutAttempt(t *testing.T) {
	synctest.Test(t, coordinatorAcceptsCompletionFromTimedOutAttempt)
}

func coordinatorAcceptsCompletionFromTimedOutAttempt(t *testing.T) {
	c := newTestCoordinator(t, []string{"s0"}, 1)
	slow := c.requestTask()
	time.Sleep(testTimeout + time.Millisecond)
	c.requestTask() // attempt 1 starts

	// The slow attempt finishes first: it wins.
	completeMap(t, c, slow, "loc-slow")

	assertLocations(t, c.requestTask().Locations, []string{"loc-slow"})
}

func TestCoordinatorIgnoresCompletionOfFinishedTask(t *testing.T) {
	synctest.Test(t, coordinatorIgnoresCompletionOfFinishedTask)
}

func coordinatorIgnoresCompletionOfFinishedTask(t *testing.T) {
	c := newTestCoordinator(t, []string{"s0"}, 1)
	slow := c.requestTask()
	time.Sleep(testTimeout + time.Millisecond)
	fast := c.requestTask()

	completeMap(t, c, fast, "loc-fast")
	completeMap(t, c, slow, "loc-slow") // late: ignored, not an error

	assertLocations(t, c.requestTask().Locations, []string{"loc-fast"})
}

// ---- Failed attempts ----

func TestCoordinatorReissuesTaskAtOnceAfterFailure(t *testing.T) {
	c := newTestCoordinator(t, []string{"s0"}, 1)
	failAttempt(t, c, c.requestTask(), "boom")

	assertAssignment(t, c.requestTask(), mapTask, 0, 1) // no timeout wait
}

func TestCoordinatorDoesNotReissueWhenAnOlderAttemptFails(t *testing.T) {
	synctest.Test(t, coordinatorDoesNotReissueWhenAnOlderAttemptFails)
}

func coordinatorDoesNotReissueWhenAnOlderAttemptFails(t *testing.T) {
	c := newTestCoordinator(t, []string{"s0"}, 1)
	old := c.requestTask()
	time.Sleep(testTimeout + time.Millisecond)
	c.requestTask() // attempt 1, still running

	failAttempt(t, c, old, "boom")

	assertAssignment(t, c.requestTask(), waitTask, 0, 0)
}

func TestCoordinatorIgnoresFailureOfCompletedTask(t *testing.T) {
	synctest.Test(t, coordinatorIgnoresFailureOfCompletedTask)
}

func coordinatorIgnoresFailureOfCompletedTask(t *testing.T) {
	c := newTestCoordinator(t, []string{"s0"}, 1)
	slow := c.requestTask()
	time.Sleep(testTimeout + time.Millisecond)
	completeMap(t, c, c.requestTask(), "loc-0")

	failAttempt(t, c, slow, "boom")

	assertAssignment(t, c.requestTask(), reduceTask, 0, 0)
}

func TestCoordinatorFailsJobAfterMaxAttempts(t *testing.T) {
	c, err := newCoordinator([]string{"s0", "s1"}, 1, coordinatorOptions{TaskTimeout: testTimeout, MaxAttempts: 2})
	mustDo(t, err)

	failAttempt(t, c, c.requestTask(), "first") // map 0, attempt 0
	assertNotDone(t, c)
	failAttempt(t, c, c.requestTask(), "second") // map 0 again, attempt 1

	assertDone(t, c)
	if c.err() == nil || !strings.Contains(c.err().Error(), "second") {
		t.Fatalf("err() = %v, want an error carrying the last failure", c.err())
	}
	assertAssignment(t, c.requestTask(), exitTask, 0, 0)
}

func TestCoordinatorDefaultsToFourAttempts(t *testing.T) {
	c, err := newCoordinator([]string{"s0"}, 1, coordinatorOptions{TaskTimeout: testTimeout})
	mustDo(t, err)

	for range 3 {
		failAttempt(t, c, c.requestTask(), "boom")
	}
	assertNotDone(t, c)
	failAttempt(t, c, c.requestTask(), "boom")
	assertDone(t, c)
}

func TestCoordinatorErrIsNilAfterSuccess(t *testing.T) {
	c := newTestCoordinator(t, []string{"s0"}, 1)
	completeMap(t, c, c.requestTask(), "loc-0")
	completeTask(t, c, c.requestTask())

	assertDone(t, c)
	if err := c.err(); err != nil {
		t.Fatalf("err() = %v after success, want nil", err)
	}
}

func TestCoordinatorIgnoresFailuresAfterJobFailed(t *testing.T) {
	c, err := newCoordinator([]string{"s0", "s1"}, 1, coordinatorOptions{TaskTimeout: testTimeout, MaxAttempts: 1})
	mustDo(t, err)
	map0, map1 := c.requestTask(), c.requestTask()
	failAttempt(t, c, map0, "first") // job over
	jobErr := c.err()

	failAttempt(t, c, map1, "second") // must not end the job a second time

	if c.err() != jobErr {
		t.Fatalf("err() changed after the job failed: %v", c.err())
	}
}

func TestCoordinatorIgnoresLateCompletionAfterJobFailed(t *testing.T) {
	synctest.Test(t, coordinatorIgnoresLateCompletionAfterJobFailed)
}

func coordinatorIgnoresLateCompletionAfterJobFailed(t *testing.T) {
	c, err := newCoordinator([]string{"s0"}, 1, coordinatorOptions{TaskTimeout: testTimeout, MaxAttempts: 1})
	mustDo(t, err)
	completeMap(t, c, c.requestTask(), "loc-0")
	slow := c.requestTask() // reduce 0, attempt 0
	time.Sleep(testTimeout + time.Millisecond)
	failAttempt(t, c, c.requestTask(), "boom") // attempt 1 fails: job over
	jobErr := c.err()

	completeTask(t, c, slow) // the slow attempt finishes after all

	if c.err() != jobErr {
		t.Fatalf("err() = %v after a late completion, want the failure to stand", c.err())
	}
	assertAssignment(t, c.requestTask(), exitTask, 0, 0)
}

func TestCoordinatorRejectsInvalidFailures(t *testing.T) {
	cases := []struct {
		name string
		f    failure
	}{
		{"zero kind", failure{Task: 0, Attempt: 0}},
		{"task out of range", failure{Kind: mapTask, Task: 5, Attempt: 0}},
		{"attempt never handed out", failure{Kind: mapTask, Task: 0, Attempt: 3}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := newTestCoordinator(t, []string{"s0"}, 1)
			c.requestTask()

			if err := c.reportFailure(tc.f); err == nil {
				t.Fatalf("reportFailure(%+v): got no error", tc.f)
			}
		})
	}
}

// ---- Invalid reports ----

func TestCoordinatorRejectsInvalidCompletions(t *testing.T) {
	cases := []struct {
		name string
		done completion
	}{
		{"zero kind", completion{Task: 0, Attempt: 0, Location: "loc"}},
		{"wait is not a task", completion{Kind: waitTask, Task: 0, Attempt: 0}},
		{"negative task", completion{Kind: mapTask, Task: -1, Attempt: 0, Location: "loc"}},
		{"task out of range", completion{Kind: mapTask, Task: 2, Attempt: 0, Location: "loc"}},
		{"attempt never handed out", completion{Kind: mapTask, Task: 0, Attempt: 1, Location: "loc"}},
		{"map without location", completion{Kind: mapTask, Task: 0, Attempt: 0}},
		{"reduce never handed out", completion{Kind: reduceTask, Task: 0, Attempt: 0}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := newTestCoordinator(t, []string{"s0", "s1"}, 1)
			c.requestTask() // map 0, attempt 0

			if err := c.reportCompletion(tc.done); err == nil {
				t.Fatalf("reportCompletion(%+v): got no error", tc.done)
			}
		})
	}
}

// ---- Concurrency ----

func TestCoordinatorNeverHandsOutATaskTwiceConcurrently(t *testing.T) {
	const workers = 50
	splits := make([]string, workers)
	c := newTestCoordinator(t, splits, 1)

	got := make([]assignment, workers)
	var wg sync.WaitGroup
	for w := range workers {
		wg.Go(func() { got[w] = c.requestTask() })
	}
	wg.Wait()

	seen := make(map[int]bool)
	for _, a := range got {
		if a.Kind != mapTask || seen[a.Task] {
			t.Fatalf("got %+v; want each map task exactly once", a)
		}
		seen[a.Task] = true
	}
}

func TestCoordinatorHandlesRequestsAndReportsConcurrently(t *testing.T) {
	const workers = 8
	splits := make([]string, 20)
	c := newTestCoordinator(t, splits, 5)

	errs := make([]error, workers)
	var wg sync.WaitGroup
	for w := range workers {
		wg.Go(func() { errs[w] = runFakeWorker(c) })
	}
	wg.Wait()

	for _, err := range errs {
		mustDo(t, err)
	}
	assertDone(t, c)
}

// runFakeWorker asks for tasks and reports each one done at once, until told to exit.
// It returns an error instead of failing the test, because it runs in a goroutine.
func runFakeWorker(c *coordinator) error {
	for {
		a := c.requestTask()
		switch a.Kind {
		case mapTask, reduceTask:
			if err := c.reportCompletion(completion{Kind: a.Kind, Task: a.Task, Attempt: a.Attempt, Location: "loc"}); err != nil {
				return err
			}
		case waitTask:
			runtime.Gosched()
		case exitTask:
			return nil
		}
	}
}

// ---- Helpers ----

func newTestCoordinator(t *testing.T, splits []string, nReduce int) *coordinator {
	t.Helper()
	c, err := newCoordinator(splits, nReduce, coordinatorOptions{TaskTimeout: testTimeout})
	mustDo(t, err)
	return c
}

// failAttempt reports an assignment as failed.
func failAttempt(t *testing.T, c *coordinator, a assignment, message string) {
	t.Helper()
	mustDo(t, c.reportFailure(failure{Kind: a.Kind, Task: a.Task, Attempt: a.Attempt, Err: message}))
}

// completeMap reports a map assignment as done, with its shuffle location.
func completeMap(t *testing.T, c *coordinator, a assignment, location string) {
	t.Helper()
	mustDo(t, c.reportCompletion(completion{Kind: a.Kind, Task: a.Task, Attempt: a.Attempt, Location: location}))
}

// completeTask reports a reduce assignment as done.
func completeTask(t *testing.T, c *coordinator, a assignment) {
	t.Helper()
	mustDo(t, c.reportCompletion(completion{Kind: a.Kind, Task: a.Task, Attempt: a.Attempt}))
}

// assertAssignment checks kind, task and attempt. For wait and exit only the kind matters.
func assertAssignment(t *testing.T, got assignment, kind taskKind, task, attempt int) {
	t.Helper()
	if got.Kind != kind {
		t.Fatalf("got assignment %+v; want kind %v", got, kind)
	}
	if (kind == mapTask || kind == reduceTask) && (got.Task != task || got.Attempt != attempt) {
		t.Fatalf("got task %d attempt %d; want task %d attempt %d", got.Task, got.Attempt, task, attempt)
	}
}

func assertLocations(t *testing.T, got, want []string) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Fatalf("locations: got %q, want %q", got, want)
	}
}

func assertDone(t *testing.T, c *coordinator) {
	t.Helper()
	select {
	case <-c.done():
	default:
		t.Fatal("done channel is still open; want closed")
	}
}

func assertNotDone(t *testing.T, c *coordinator) {
	t.Helper()
	select {
	case <-c.done():
		t.Fatal("done channel is closed before the job finished")
	default:
	}
}
