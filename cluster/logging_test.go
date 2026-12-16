package cluster_test

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/LucasNobrega/mapreduce/cluster"
	"github.com/LucasNobrega/mapreduce/file"
	"github.com/LucasNobrega/mapreduce/internal/logtest"
)

// Without an ID, a worker is named after its machine and process, and the
// coordinator's log says which worker had which task.
func TestAWorkerIsNamedAfterItsHostAndProcess(t *testing.T) {
	dir := t.TempDir()
	paths, _ := writeCorpus(t, dir, 1)
	coordinatorLogger, coordinatorLogs := logtest.New()
	workerLogger, workerLogs := logtest.New()
	coordinator := startCoordinator(t, cluster.CoordinatorConfig{Input: file.NewInput(paths...), Reduces: 1, Linger: time.Second, Logger: coordinatorLogger})
	cfg := workerConfig(t, coordinator.addr, dir, paths)
	cfg.Logger = workerLogger

	mustDo(t, cluster.RunWorker(context.Background(), wordCount, cfg))

	mustDo(t, coordinator.wait())
	host, err := os.Hostname()
	mustDo(t, err)
	want := fmt.Sprintf("%s-%d", host, os.Getpid())
	logtest.AssertAttrs(t, coordinatorLogs.Find(t, "task assigned")[0], map[string]any{"worker": want})
	logtest.AssertAttrs(t, workerLogs.Only(t, "job over, exiting"), map[string]any{"worker": want})
}
