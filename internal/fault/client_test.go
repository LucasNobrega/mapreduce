package fault_test

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/LucasNobrega/mapreduce/internal/fault"
	"github.com/LucasNobrega/mapreduce/internal/worker"
)

func TestZeroRatesPassEveryCallThrough(t *testing.T) {
	coord := &recordingClient{assignment: mapAssignment}
	client := fault.New(fault.Rates{}, 1, 0).Client(coord)

	for range 100 {
		a, err := client.RequestTask(ctx, "w")
		mustDo(t, err)
		if a.Kind != mapAssignment.Kind || a.Task != mapAssignment.Task {
			t.Fatalf("assignment %+v, want %+v", a, mapAssignment)
		}
		mustDo(t, client.ReportCompletion(ctx, completion))
		mustDo(t, client.ReportFailure(ctx, failure))
	}
	assertCount(t, "calls that reached the coordinator", coord.calls(), 300)
}

func TestADroppedRequestNeverReachesTheCoordinator(t *testing.T) {
	coord := &recordingClient{assignment: mapAssignment}
	client := fault.New(fault.Rates{DropRequest: 1}, 1, 0).Client(coord)

	_, err := client.RequestTask(ctx, "w")
	assertUnreachable(t, err)
	assertUnreachable(t, client.ReportCompletion(ctx, completion))
	assertUnreachable(t, client.ReportFailure(ctx, failure))
	assertCount(t, "calls that reached the coordinator", coord.calls(), 0)
}

// The nasty case: the coordinator did the work, and the worker never heard.
func TestADroppedReplyReachesTheCoordinatorButNotTheWorker(t *testing.T) {
	coord := &recordingClient{assignment: mapAssignment}
	client := fault.New(fault.Rates{DropReply: 1}, 1, 0).Client(coord)

	_, err := client.RequestTask(ctx, "w")
	assertUnreachable(t, err)
	assertUnreachable(t, client.ReportCompletion(ctx, completion))
	assertUnreachable(t, client.ReportFailure(ctx, failure))
	assertCount(t, "calls that reached the coordinator", coord.calls(), 3)
}

func TestADelayedCallWaitsLessThanMaxDelay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		coord := &recordingClient{assignment: mapAssignment}
		client := fault.New(fault.Rates{Delay: 1, MaxDelay: time.Second}, 1, 0).Client(coord)

		start := time.Now()
		for range 10 {
			callStart := time.Now()
			mustDo(t, client.ReportCompletion(ctx, completion))
			if waited := time.Since(callStart); waited >= time.Second {
				t.Fatalf("a call waited %v, want less than MaxDelay (1s)", waited)
			}
		}
		if time.Since(start) == 0 {
			t.Fatal("no call waited at all")
		}
		assertCount(t, "calls that reached the coordinator", coord.calls(), 10)
	})
}

func TestADelayedCallGivesUpWhenItsContextEnds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		coord := &recordingClient{assignment: mapAssignment}
		client := fault.New(fault.Rates{Delay: 1, MaxDelay: time.Hour}, 1, 0).Client(coord)
		callCtx, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()

		err := client.ReportCompletion(callCtx, completion)

		assertIs(t, err, context.DeadlineExceeded)
		assertCount(t, "calls that reached the coordinator", coord.calls(), 0)
	})
}

// assertUnreachable checks that the worker would retry the call, and that the
// error says it was injected.
func assertUnreachable(t *testing.T, err error) {
	t.Helper()
	assertIs(t, err, worker.ErrUnreachable)
	assertIs(t, err, fault.ErrInjected)
}
