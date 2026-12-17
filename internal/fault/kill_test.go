package fault_test

import (
	"testing"

	"github.com/LucasNobrega/mapreduce/internal/coordinator"
	"github.com/LucasNobrega/mapreduce/internal/fault"
)

func TestKillOnAssignKillsTheWorkerOnceItHasATask(t *testing.T) {
	for _, kind := range []coordinator.TaskKind{coordinator.MapTask, coordinator.ReduceTask} {
		coord := &recordingClient{assignment: coordinator.Assignment{Kind: kind}}
		f := fault.New(fault.Rates{KillOnAssign: 1}, 1, 0)

		_, err := f.Client(coord).RequestTask(ctx, "w")

		assertIs(t, err, fault.ErrKilled)
		assertDead(t, f)
		assertCount(t, "requests that reached the coordinator", coord.requests, 1) // the task is assigned, and orphaned
	}
}

func TestKillOnAssignSparesAWorkerWithNothingToDo(t *testing.T) {
	for _, kind := range []coordinator.TaskKind{coordinator.WaitTask, coordinator.ExitTask} {
		coord := &recordingClient{assignment: coordinator.Assignment{Kind: kind}}
		f := fault.New(fault.Rates{KillOnAssign: 1}, 1, 0)

		_, err := f.Client(coord).RequestTask(ctx, "w")

		mustDo(t, err)
		if f.Dead() {
			t.Fatalf("killed on a %v assignment", kind)
		}
	}
}

// A crash runs no cleanup: the write never happens, and neither does Abort,
// so whatever the attempt had written stays behind.
func TestKillMidWriteStopsAShuffleWriteAndItsAbort(t *testing.T) {
	shuffle := &recordingShuffle{}
	f := fault.New(fault.Rates{KillMidWrite: 1}, 1, 0)
	w, err := f.Shuffle(shuffle).Create(0, 0)
	mustDo(t, err)

	assertIs(t, w.Write(0, record), fault.ErrKilled)
	assertIs(t, w.Abort(), fault.ErrKilled)

	assertDead(t, f)
	assertCount(t, "writes that reached the shuffle", shuffle.writes, 0)
	assertCount(t, "aborts that reached the shuffle", shuffle.aborts, 0)
}

func TestKillMidWriteStopsAnOutputWriteAndItsAbort(t *testing.T) {
	output := &recordingOutput{}
	f := fault.New(fault.Rates{KillMidWrite: 1}, 1, 0)
	w, err := f.Output(output).Create(0, 0)
	mustDo(t, err)

	assertIs(t, w.Write(record), fault.ErrKilled)
	assertIs(t, w.Abort(), fault.ErrKilled)

	assertDead(t, f)
	assertCount(t, "writes that reached the output", output.writes, 0)
	assertCount(t, "aborts that reached the output", output.aborts, 0)
}

// The output is committed, and the coordinator never hears of it.
func TestKillBeforeReportDropsTheCompletionReport(t *testing.T) {
	coord := &recordingClient{assignment: mapAssignment}
	f := fault.New(fault.Rates{KillBeforeReport: 1}, 1, 0)

	err := f.Client(coord).ReportCompletion(ctx, completion)

	assertIs(t, err, fault.ErrKilled)
	assertDead(t, f)
	assertCount(t, "completions that reached the coordinator", len(coord.completions), 0)
}

func TestADeadWorkerReachesNothing(t *testing.T) {
	coord := &recordingClient{assignment: mapAssignment}
	shuffle := &recordingShuffle{}
	output := &recordingOutput{}
	f := fault.New(fault.Rates{KillOnAssign: 1}, 1, 0)
	client := f.Client(coord)
	_, err := client.RequestTask(ctx, "w")
	assertIs(t, err, fault.ErrKilled)

	_, err = client.RequestTask(ctx, "w")
	assertIs(t, err, fault.ErrKilled)
	assertIs(t, client.ReportCompletion(ctx, completion), fault.ErrKilled)
	assertIs(t, client.ReportFailure(ctx, failure), fault.ErrKilled)
	_, err = f.Shuffle(shuffle).Create(0, 0)
	assertIs(t, err, fault.ErrKilled)
	for _, err := range f.Shuffle(shuffle).Read("location", 0) {
		assertIs(t, err, fault.ErrKilled)
	}
	_, err = f.Output(output).Create(0, 0)
	assertIs(t, err, fault.ErrKilled)

	assertCount(t, "calls that reached the coordinator", coord.calls(), 1)
	assertCount(t, "calls that reached the shuffle", shuffle.creates+shuffle.reads, 0)
	assertCount(t, "calls that reached the output", output.creates, 0)
}

func TestAWriterOpenedBeforeTheKillDiesWithTheWorker(t *testing.T) {
	coord := &recordingClient{assignment: mapAssignment}
	shuffle := &recordingShuffle{}
	f := fault.New(fault.Rates{KillBeforeReport: 1}, 1, 0)
	w, err := f.Shuffle(shuffle).Create(0, 0)
	mustDo(t, err)
	assertIs(t, f.Client(coord).ReportCompletion(ctx, completion), fault.ErrKilled)

	assertIs(t, w.Write(0, record), fault.ErrKilled)
	_, err = w.Commit()
	assertIs(t, err, fault.ErrKilled)
	assertCount(t, "calls that reached the writer", shuffle.writes+shuffle.commits, 0)
}

func assertDead(t *testing.T, f *fault.Injector) {
	t.Helper()
	if !f.Dead() {
		t.Fatal("the worker is still alive")
	}
}
