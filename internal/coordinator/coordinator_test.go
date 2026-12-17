package coordinator

import (
	"runtime"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

func TestCoordinatorHandsOutEachMapTaskOnce(t *testing.T) {
	c := newTestCoordinator(t, []string{"s0", "s1", "s2"}, 4)

	for i, split := range []string{"s0", "s1", "s2"} {
		a := c.RequestTask(testWorker)
		assertAssignment(t, a, MapTask, i, 0)
		if a.Split != split || a.NReduce != 4 {
			t.Fatalf("map %d: got split %q, NReduce %d; want %q, 4", i, a.Split, a.NReduce, split)
		}
	}
}

func TestCoordinatorWaitsWhileMapsRun(t *testing.T) {
	c := newTestCoordinator(t, []string{"s0"}, 2)
	c.RequestTask(testWorker) // map 0, still running

	assertAssignment(t, c.RequestTask(testWorker), WaitTask, 0, 0)
}

func TestCoordinatorStartsReducesOnlyAfterAllMaps(t *testing.T) {
	c := newTestCoordinator(t, []string{"s0", "s1"}, 3)
	completeMap(t, c, c.RequestTask(testWorker), "loc-0")
	c.RequestTask(testWorker) // map 1, still running

	assertAssignment(t, c.RequestTask(testWorker), WaitTask, 0, 0)
}

func TestCoordinatorGivesEachReduceEveryMapLocation(t *testing.T) {
	c := newTestCoordinator(t, []string{"s0", "s1"}, 3)
	completeMap(t, c, c.RequestTask(testWorker), "loc-0")
	completeMap(t, c, c.RequestTask(testWorker), "loc-1")

	for y := range 3 {
		a := c.RequestTask(testWorker)
		assertAssignment(t, a, ReduceTask, y, 0)
		assertLocations(t, a.Locations, []string{"loc-0", "loc-1"})
	}
}

func TestCoordinatorWaitsWhileReducesRun(t *testing.T) {
	c := newTestCoordinator(t, []string{"s0"}, 1)
	completeMap(t, c, c.RequestTask(testWorker), "loc-0")
	c.RequestTask(testWorker) // reduce 0, still running

	assertAssignment(t, c.RequestTask(testWorker), WaitTask, 0, 0)
}

func TestCoordinatorWithNoInputStillRunsReduces(t *testing.T) {
	c := newTestCoordinator(t, nil, 2)

	for y := range 2 {
		a := c.RequestTask(testWorker)
		assertAssignment(t, a, ReduceTask, y, 0)
		assertLocations(t, a.Locations, nil)
	}
}

func TestNewRejectsZeroReduceTasks(t *testing.T) {
	if _, err := New([]string{"s0"}, 0, Options{}); err == nil {
		t.Fatal("New with 0 reduce tasks: got no error")
	}
}

func TestNewRejectsNegativeOptions(t *testing.T) {
	for _, opts := range []Options{
		{TaskTimeout: -time.Second},
		{MaxAttempts: -1},
	} {
		if _, err := New([]string{"s0"}, 1, opts); err == nil {
			t.Fatalf("New with %+v: got no error", opts)
		}
	}
}

func TestCoordinatorDefaultTimeoutIsTenSeconds(t *testing.T) {
	synctest.Test(t, coordinatorDefaultTimeoutIsTenSeconds)
}

func coordinatorDefaultTimeoutIsTenSeconds(t *testing.T) {
	c, err := New([]string{"s0"}, 1, Options{}) // zero value: defaults
	mustDo(t, err)
	c.RequestTask(testWorker)

	time.Sleep(10*time.Second - time.Millisecond)
	assertAssignment(t, c.RequestTask(testWorker), WaitTask, 0, 0)

	time.Sleep(2 * time.Millisecond)
	assertAssignment(t, c.RequestTask(testWorker), MapTask, 0, 1)
}

func TestCoordinatorSignalsDoneAndExitsWhenAllReducesComplete(t *testing.T) {
	c := newTestCoordinator(t, []string{"s0"}, 2)
	completeMap(t, c, c.RequestTask(testWorker), "loc-0")
	completeTask(t, c, c.RequestTask(testWorker))
	lastReduce := c.RequestTask(testWorker)

	assertNotDone(t, c)
	completeTask(t, c, lastReduce)
	assertDone(t, c)

	assertAssignment(t, c.RequestTask(testWorker), ExitTask, 0, 0)
}

func TestCoordinatorToleratesCompletionsAfterDone(t *testing.T) {
	c := newTestCoordinator(t, []string{"s0"}, 1)
	completeMap(t, c, c.RequestTask(testWorker), "loc-0")
	reduce := c.RequestTask(testWorker)
	completeTask(t, c, reduce)

	// A duplicate report must not close the done channel a second time (that panics).
	completeTask(t, c, reduce)
	assertDone(t, c)
}

func TestCoordinatorRejectsInvalidCompletions(t *testing.T) {
	cases := []struct {
		name string
		done Completion
	}{
		{"zero kind", Completion{Task: 0, Attempt: 0, Location: "loc"}},
		{"wait is not a task", Completion{Kind: WaitTask, Task: 0, Attempt: 0}},
		{"negative task", Completion{Kind: MapTask, Task: -1, Attempt: 0, Location: "loc"}},
		{"task out of range", Completion{Kind: MapTask, Task: 2, Attempt: 0, Location: "loc"}},
		{"attempt never handed out", Completion{Kind: MapTask, Task: 0, Attempt: 1, Location: "loc"}},
		{"map without location", Completion{Kind: MapTask, Task: 0, Attempt: 0}},
		{"reduce never handed out", Completion{Kind: ReduceTask, Task: 0, Attempt: 0}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := newTestCoordinator(t, []string{"s0", "s1"}, 1)
			c.RequestTask(testWorker) // map 0, attempt 0

			if err := c.ReportCompletion(tc.done); err == nil {
				t.Fatalf("reportCompletion(%+v): got no error", tc.done)
			}
		})
	}
}

func TestCoordinatorNeverHandsOutATaskTwiceConcurrently(t *testing.T) {
	const workers = 50
	splits := make([]string, workers)
	c := newTestCoordinator(t, splits, 1)

	got := make([]Assignment, workers)
	var wg sync.WaitGroup
	for w := range workers {
		wg.Go(func() { got[w] = c.RequestTask(testWorker) })
	}
	wg.Wait()

	seen := make(map[int]bool)
	for _, a := range got {
		if a.Kind != MapTask || seen[a.Task] {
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
func runFakeWorker(c *Coordinator) error {
	for {
		a := c.RequestTask(testWorker)
		switch a.Kind {
		case MapTask, ReduceTask:
			if err := c.ReportCompletion(Completion{Kind: a.Kind, Task: a.Task, Attempt: a.Attempt, Location: "loc"}); err != nil {
				return err
			}
		case WaitTask:
			runtime.Gosched()
		case ExitTask:
			return nil
		}
	}
}

func TestEveryCoordinatorHasItsOwnJobID(t *testing.T) {
	a, b := newTestCoordinator(t, []string{"s0"}, 1), newTestCoordinator(t, []string{"s0"}, 1)

	if a.JobID() == "" || a.JobID() == b.JobID() {
		t.Fatalf("job IDs %q and %q, want two different non-empty IDs", a.JobID(), b.JobID())
	}
}
