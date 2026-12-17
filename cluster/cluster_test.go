package cluster_test

import (
	"context"
	"errors"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/LucasNobrega/mapreduce"
	"github.com/LucasNobrega/mapreduce/cluster"
	"github.com/LucasNobrega/mapreduce/file"
)

func TestAJobRunsOnACoordinatorAndThreeWorkers(t *testing.T) {
	dir := t.TempDir()
	paths, want := writeCorpus(t, dir, 3)
	coordinator := startCoordinator(t, cluster.CoordinatorConfig{Input: file.NewInput(paths...), Reduces: 4, Linger: time.Second})
	cfg := workerConfig(t, coordinator.addr, dir, paths)

	errs := runWorkers(3, wordCount, cfg)

	for _, err := range errs {
		mustDo(t, err) // nil: told to exit, not left facing a closed port
	}
	mustDo(t, coordinator.wait())
	assertCounts(t, readCounts(t, dir+"/out"), want)
}

// A worker that asks after the job has ended is told to exit, as long as the
// coordinator is still lingering.
func TestALateWorkerIsToldToExit(t *testing.T) {
	dir := t.TempDir()
	paths, _ := writeCorpus(t, dir, 1)
	coordinator := startCoordinator(t, cluster.CoordinatorConfig{Input: file.NewInput(paths...), Reduces: 1, Linger: time.Hour})
	cfg := workerConfig(t, coordinator.addr, dir, paths)
	mustDo(t, cluster.RunWorker(context.Background(), wordCount, cfg))

	late := cluster.RunWorker(context.Background(), wordCount, cfg)

	mustDo(t, late)
	coordinator.cancel() // cut the hour short
	mustDo(t, coordinator.wait())
}

func TestRunCoordinatorReturnsTheJobError(t *testing.T) {
	dir := t.TempDir()
	paths, _ := writeCorpus(t, dir, 1)
	coordinator := startCoordinator(t, cluster.CoordinatorConfig{Input: file.NewInput(paths...), Reduces: 1, MaxAttempts: 1, Linger: time.Second})
	failing := mapreduce.Job{Map: failingMap, Reduce: countValues}

	mustDo(t, cluster.RunWorker(context.Background(), failing, workerConfig(t, coordinator.addr, dir, paths)))

	if err := coordinator.wait(); err == nil || !strings.Contains(err.Error(), "bad record") {
		t.Fatalf("RunCoordinator = %v, want the map error", err)
	}
}

func TestRunCoordinatorReturnsTheContextErrorBeforeTheJobEnds(t *testing.T) {
	dir := t.TempDir()
	paths, _ := writeCorpus(t, dir, 1)
	coordinator := startCoordinator(t, cluster.CoordinatorConfig{Input: file.NewInput(paths...), Reduces: 1})

	coordinator.cancel() // no worker ever came

	if err := coordinator.wait(); !errors.Is(err, context.Canceled) {
		t.Fatalf("RunCoordinator = %v, want context.Canceled", err)
	}
}

func TestRunCoordinatorRejectsAnInvalidConfig(t *testing.T) {
	input := file.NewInput()
	cases := []struct {
		name string
		cfg  cluster.CoordinatorConfig
	}{
		{"no listener", cluster.CoordinatorConfig{Input: input, Reduces: 1}},
		{"no input", cluster.CoordinatorConfig{Listener: listen(t), Reduces: 1}},
		{"zero reduces", cluster.CoordinatorConfig{Listener: listen(t), Input: input}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := cluster.RunCoordinator(context.Background(), tc.cfg); err == nil {
				t.Fatal("got no error")
			}
		})
	}
}

func TestRunWorkerRejectsAnInvalidConfig(t *testing.T) {
	dir := t.TempDir()
	valid := workerConfig(t, "127.0.0.1:1", dir, nil)
	cases := []struct {
		name string
		job  mapreduce.Job
		edit func(*cluster.WorkerConfig)
	}{
		{"no coordinator address", wordCount, func(c *cluster.WorkerConfig) { c.Coordinator = "" }},
		{"no input", wordCount, func(c *cluster.WorkerConfig) { c.Input = nil }},
		{"no shuffle", wordCount, func(c *cluster.WorkerConfig) { c.Shuffle = nil }},
		{"no output", wordCount, func(c *cluster.WorkerConfig) { c.Output = nil }},
		{"no map", mapreduce.Job{Reduce: countValues}, func(*cluster.WorkerConfig) {}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := valid
			tc.edit(&cfg)
			// Nobody listens at the address: without a config check, the worker
			// would retry until the deadline instead of failing at once.
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			if err := cluster.RunWorker(ctx, tc.job, cfg); err == nil || errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("RunWorker = %v, want a config error", err)
			}
		})
	}
}

func listen(t *testing.T) net.Listener {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	mustDo(t, err)
	t.Cleanup(func() { _ = l.Close() })
	return l
}
