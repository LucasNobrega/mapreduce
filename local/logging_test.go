package local_test

import (
	"context"
	"testing"

	"github.com/LucasNobrega/mapreduce/internal/logtest"
	"github.com/LucasNobrega/mapreduce/local"
	"github.com/LucasNobrega/mapreduce/memory"
)

func TestRunLogsToItsLoggerWithNamedWorkers(t *testing.T) {
	logger, logs := logtest.New()
	cfg := local.Config{Input: memory.NewInput(lines...), Output: memory.NewOutput(), Reduces: 2, Workers: 2, Logger: logger}

	mustDo(t, local.Run(context.Background(), wordCount, cfg))

	logs.Only(t, "job finished")
	for _, r := range logs.Find(t, "task assigned") {
		if worker, _ := r["worker"].(string); worker != "local-0" && worker != "local-1" {
			t.Fatalf("task assigned to worker %q, want local-0 or local-1", worker)
		}
	}
	if got := len(logs.Find(t, "task done")); got != len(lines)+2 {
		t.Fatalf("%d \"task done\" records from the workers, want %d", got, len(lines)+2)
	}
}
