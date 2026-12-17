package coordinator

import (
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

func TestCoordinatorReissuesTaskAtOnceAfterFailure(t *testing.T) {
	c := newTestCoordinator(t, []string{"s0"}, 1)
	failAttempt(t, c, c.RequestTask(testWorker), "boom")

	assertAssignment(t, c.RequestTask(testWorker), MapTask, 0, 1) // no timeout wait
}

func TestCoordinatorDoesNotReissueWhenAnOlderAttemptFails(t *testing.T) {
	synctest.Test(t, coordinatorDoesNotReissueWhenAnOlderAttemptFails)
}

func coordinatorDoesNotReissueWhenAnOlderAttemptFails(t *testing.T) {
	c := newTestCoordinator(t, []string{"s0"}, 1)
	old := c.RequestTask(testWorker)
	time.Sleep(testTimeout + time.Millisecond)
	c.RequestTask(testWorker) // attempt 1, still running

	failAttempt(t, c, old, "boom")

	assertAssignment(t, c.RequestTask(testWorker), WaitTask, 0, 0)
}

func TestCoordinatorIgnoresFailureOfCompletedTask(t *testing.T) {
	synctest.Test(t, coordinatorIgnoresFailureOfCompletedTask)
}

func coordinatorIgnoresFailureOfCompletedTask(t *testing.T) {
	c := newTestCoordinator(t, []string{"s0"}, 1)
	slow := c.RequestTask(testWorker)
	time.Sleep(testTimeout + time.Millisecond)
	completeMap(t, c, c.RequestTask(testWorker), "loc-0")

	failAttempt(t, c, slow, "boom")

	assertAssignment(t, c.RequestTask(testWorker), ReduceTask, 0, 0)
}

func TestCoordinatorFailsJobAfterMaxAttempts(t *testing.T) {
	c, err := New([]string{"s0", "s1"}, 1, Options{TaskTimeout: testTimeout, MaxAttempts: 2})
	mustDo(t, err)

	failAttempt(t, c, c.RequestTask(testWorker), "first") // map 0, attempt 0
	assertNotDone(t, c)
	failAttempt(t, c, c.RequestTask(testWorker), "second") // map 0 again, attempt 1

	assertDone(t, c)
	if c.Err() == nil || !strings.Contains(c.Err().Error(), "second") {
		t.Fatalf("err() = %v, want an error carrying the last failure", c.Err())
	}
	assertAssignment(t, c.RequestTask(testWorker), ExitTask, 0, 0)
}

func TestCoordinatorDefaultsToFourAttempts(t *testing.T) {
	c, err := New([]string{"s0"}, 1, Options{TaskTimeout: testTimeout})
	mustDo(t, err)

	for range 3 {
		failAttempt(t, c, c.RequestTask(testWorker), "boom")
	}
	assertNotDone(t, c)
	failAttempt(t, c, c.RequestTask(testWorker), "boom")
	assertDone(t, c)
}

func TestCoordinatorErrIsNilAfterSuccess(t *testing.T) {
	c := newTestCoordinator(t, []string{"s0"}, 1)
	completeMap(t, c, c.RequestTask(testWorker), "loc-0")
	completeTask(t, c, c.RequestTask(testWorker))

	assertDone(t, c)
	if err := c.Err(); err != nil {
		t.Fatalf("err() = %v after success, want nil", err)
	}
}

func TestCoordinatorIgnoresFailuresAfterJobFailed(t *testing.T) {
	c, err := New([]string{"s0", "s1"}, 1, Options{TaskTimeout: testTimeout, MaxAttempts: 1})
	mustDo(t, err)
	map0, map1 := c.RequestTask(testWorker), c.RequestTask(testWorker)
	failAttempt(t, c, map0, "first") // job over
	jobErr := c.Err()

	failAttempt(t, c, map1, "second") // must not end the job a second time

	if c.Err() != jobErr {
		t.Fatalf("err() changed after the job failed: %v", c.Err())
	}
}

func TestCoordinatorIgnoresLateCompletionAfterJobFailed(t *testing.T) {
	synctest.Test(t, coordinatorIgnoresLateCompletionAfterJobFailed)
}

func coordinatorIgnoresLateCompletionAfterJobFailed(t *testing.T) {
	c, err := New([]string{"s0"}, 1, Options{TaskTimeout: testTimeout, MaxAttempts: 1})
	mustDo(t, err)
	completeMap(t, c, c.RequestTask(testWorker), "loc-0")
	slow := c.RequestTask(testWorker) // reduce 0, attempt 0
	time.Sleep(testTimeout + time.Millisecond)
	failAttempt(t, c, c.RequestTask(testWorker), "boom") // attempt 1 fails: job over
	jobErr := c.Err()

	completeTask(t, c, slow) // the slow attempt finishes after all

	if c.Err() != jobErr {
		t.Fatalf("err() = %v after a late Completion, want the Failure to stand", c.Err())
	}
	assertAssignment(t, c.RequestTask(testWorker), ExitTask, 0, 0)
}

func TestCoordinatorRejectsInvalidFailures(t *testing.T) {
	cases := []struct {
		name string
		f    Failure
	}{
		{"zero kind", Failure{Task: 0, Attempt: 0}},
		{"task out of range", Failure{Kind: MapTask, Task: 5, Attempt: 0}},
		{"attempt never handed out", Failure{Kind: MapTask, Task: 0, Attempt: 3}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := newTestCoordinator(t, []string{"s0"}, 1)
			c.RequestTask(testWorker)

			if err := c.ReportFailure(tc.f); err == nil {
				t.Fatalf("reportFailure(%+v): got no error", tc.f)
			}
		})
	}
}

// Over the network a failure report can arrive twice: the reply to the first
// copy was lost and the worker sent it again.
func TestCoordinatorCountsADuplicateFailureOnce(t *testing.T) {
	c, err := New([]string{"s0"}, 1, Options{TaskTimeout: testTimeout, MaxAttempts: 2})
	mustDo(t, err)
	first := c.RequestTask(testWorker)

	failAttempt(t, c, first, "boom")
	failAttempt(t, c, first, "boom") // the same report again, before the task is handed out
	retry := c.RequestTask(testWorker)
	failAttempt(t, c, first, "boom") // and again, while the next attempt runs

	assertNotDone(t, c)
	assertAssignment(t, retry, MapTask, 0, 1)
}

func TestCoordinatorDoesNotCountAFailureOfAnOlderAttempt(t *testing.T) {
	synctest.Test(t, coordinatorDoesNotCountAFailureOfAnOlderAttempt)
}

func coordinatorDoesNotCountAFailureOfAnOlderAttempt(t *testing.T) {
	c, err := New([]string{"s0"}, 1, Options{TaskTimeout: testTimeout, MaxAttempts: 2})
	mustDo(t, err)
	old := c.RequestTask(testWorker)
	time.Sleep(testTimeout + time.Millisecond)
	current := c.RequestTask(testWorker)

	failAttempt(t, c, old, "late")
	failAttempt(t, c, current, "boom")

	assertNotDone(t, c) // one counted failure out of two allowed
}
