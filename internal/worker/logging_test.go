package worker

import (
	"context"
	"slices"
	"testing"
	"testing/synctest"

	"github.com/LucasNobrega/mapreduce"
	"github.com/LucasNobrega/mapreduce/internal/coordinator"
	"github.com/LucasNobrega/mapreduce/internal/logtest"
	"github.com/LucasNobrega/mapreduce/memory"
)

func TestWorkerSendsItsIDWithEveryCall(t *testing.T) {
	input := memory.NewInput([]mapreduce.KeyValue{{Key: "l0", Value: "a"}})
	coord := scripted(coordinator.Assignment{Kind: coordinator.MapTask, Split: "0", NReduce: 1})
	w := testWorker(coord, input, memory.NewShuffle(), memory.NewOutput())
	w.ID = "host-42"

	mustDo(t, w.Run(context.Background()))

	if !slices.Equal(coord.requestedBy, []string{"host-42", "host-42"}) || coord.completions[0].Worker != "host-42" {
		t.Fatalf("requests by %q, completion by %q; want host-42 everywhere", coord.requestedBy, coord.completions[0].Worker)
	}
}

func TestWorkerSendsItsIDWithAFailure(t *testing.T) {
	input := memory.NewInput([]mapreduce.KeyValue{{Key: "l0", Value: "a"}})
	coord := scripted(coordinator.Assignment{Kind: coordinator.MapTask, Split: "0", NReduce: 1})
	w := testWorker(coord, input, memory.NewShuffle(), memory.NewOutput())
	w.Job.Map = failingMap
	w.ID = "host-42"

	mustDo(t, w.Run(context.Background()))

	if len(coord.failures) != 1 || coord.failures[0].Worker != "host-42" {
		t.Fatalf("failures %+v, want one from host-42", coord.failures)
	}
}

func TestWorkerLogsEachTask(t *testing.T) {
	input := memory.NewInput([]mapreduce.KeyValue{{Key: "l0", Value: "a"}})
	coord := scripted(coordinator.Assignment{Kind: coordinator.MapTask, Task: 0, Attempt: 2, Split: "0", NReduce: 1})
	w, logs := loggedWorker(coord, input)

	mustDo(t, w.Run(context.Background()))

	want := map[string]any{"level": "DEBUG", "worker": "host-42", "kind": "map", "task": 0, "attempt": 2}
	logtest.AssertAttrs(t, logs.Only(t, "task started"), want)
	logtest.AssertAttrs(t, logs.Only(t, "task done"), want)
	logtest.AssertAttrs(t, logs.Only(t, "job over, exiting"), map[string]any{"level": "INFO", "worker": "host-42"})
}

func TestWorkerLogsAFailedTask(t *testing.T) {
	input := memory.NewInput([]mapreduce.KeyValue{{Key: "l0", Value: "a"}})
	coord := scripted(coordinator.Assignment{Kind: coordinator.MapTask, Split: "0", NReduce: 1})
	w, logs := loggedWorker(coord, input)
	w.Job.Map = failingMap

	mustDo(t, w.Run(context.Background()))

	record := logs.Only(t, "task failed")
	logtest.AssertAttrs(t, record, map[string]any{"level": "WARN", "worker": "host-42", "kind": "map", "task": 0})
	if record["error"] == nil {
		t.Fatalf("the failed task's record has no error: %v", record)
	}
}

func TestWorkerLogsEachRetryOfAnUnreachableCoordinator(t *testing.T) {
	synctest.Test(t, workerLogsEachRetryOfAnUnreachableCoordinator)
}

func workerLogsEachRetryOfAnUnreachableCoordinator(t *testing.T) {
	coord := scripted()
	coord.unreachableRequests = 2
	w, logs := loggedWorker(coord, memory.NewInput())

	mustDo(t, w.Run(context.Background()))

	retries := logs.Find(t, "coordinator unreachable, retrying")
	if len(retries) != 2 {
		t.Fatalf("%d retry records, want 2", len(retries))
	}
	logtest.AssertAttrs(t, retries[0], map[string]any{"level": "WARN", "worker": "host-42"})
	if retries[0]["error"] == nil || retries[0]["wait"] == nil {
		t.Fatalf("a retry record should say what failed and how long the worker waits: %v", retries[0])
	}
}

func TestWorkerWithoutALoggerStaysSilent(t *testing.T) {
	coord := scripted()
	coord.unreachableRequests = 1
	w := testWorker(coord, memory.NewInput(), memory.NewShuffle(), memory.NewOutput())

	mustDo(t, w.Run(context.Background())) // a retry logged to a nil Logger must not panic
}

func loggedWorker(coord *scriptedCoordinator, input mapreduce.Input) (*Worker, *logtest.Buffer) {
	logger, logs := logtest.New()
	w := testWorker(coord, input, memory.NewShuffle(), memory.NewOutput())
	w.ID = "host-42"
	w.Logger = logger
	return w, logs
}
