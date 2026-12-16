package coordinator

import (
	"testing"
	"testing/synctest"
	"time"
)

func TestCoordinatorReassignsTaskAfterTimeout(t *testing.T) {
	synctest.Test(t, coordinatorReassignsTaskAfterTimeout)
}

func coordinatorReassignsTaskAfterTimeout(t *testing.T) {
	c := newTestCoordinator(t, []string{"s0"}, 1)
	c.RequestTask(testWorker) // attempt 0, its worker goes quiet

	time.Sleep(testTimeout + time.Millisecond)

	a := c.RequestTask(testWorker)
	assertAssignment(t, a, MapTask, 0, 1)
	if a.Split != "s0" {
		t.Fatalf("reassigned map has split %q, want %q", a.Split, "s0")
	}
}

func TestCoordinatorDoesNotReassignBeforeTimeout(t *testing.T) {
	synctest.Test(t, coordinatorDoesNotReassignBeforeTimeout)
}

func coordinatorDoesNotReassignBeforeTimeout(t *testing.T) {
	c := newTestCoordinator(t, []string{"s0"}, 1)
	c.RequestTask(testWorker)

	time.Sleep(testTimeout - time.Millisecond)

	assertAssignment(t, c.RequestTask(testWorker), WaitTask, 0, 0)
}

func TestCoordinatorReassignsTimedOutReduce(t *testing.T) {
	synctest.Test(t, coordinatorReassignsTimedOutReduce)
}

func coordinatorReassignsTimedOutReduce(t *testing.T) {
	c := newTestCoordinator(t, []string{"s0"}, 1)
	completeMap(t, c, c.RequestTask(testWorker), "loc-0")
	c.RequestTask(testWorker) // reduce 0, attempt 0, its worker goes quiet

	time.Sleep(testTimeout + time.Millisecond)

	a := c.RequestTask(testWorker)
	assertAssignment(t, a, ReduceTask, 0, 1)
	assertLocations(t, a.Locations, []string{"loc-0"})
}

func TestCoordinatorAcceptsCompletionFromTimedOutAttempt(t *testing.T) {
	synctest.Test(t, coordinatorAcceptsCompletionFromTimedOutAttempt)
}

func coordinatorAcceptsCompletionFromTimedOutAttempt(t *testing.T) {
	c := newTestCoordinator(t, []string{"s0"}, 1)
	slow := c.RequestTask(testWorker)
	time.Sleep(testTimeout + time.Millisecond)
	c.RequestTask(testWorker) // attempt 1 starts

	// The slow attempt finishes first: it wins.
	completeMap(t, c, slow, "loc-slow")

	assertLocations(t, c.RequestTask(testWorker).Locations, []string{"loc-slow"})
}

func TestCoordinatorIgnoresCompletionOfFinishedTask(t *testing.T) {
	synctest.Test(t, coordinatorIgnoresCompletionOfFinishedTask)
}

func coordinatorIgnoresCompletionOfFinishedTask(t *testing.T) {
	c := newTestCoordinator(t, []string{"s0"}, 1)
	slow := c.RequestTask(testWorker)
	time.Sleep(testTimeout + time.Millisecond)
	fast := c.RequestTask(testWorker)

	completeMap(t, c, fast, "loc-fast")
	completeMap(t, c, slow, "loc-slow") // late: ignored, not an error

	assertLocations(t, c.RequestTask(testWorker).Locations, []string{"loc-fast"})
}
