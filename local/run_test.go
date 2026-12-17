package local_test

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/LucasNobrega/mapreduce"
	"github.com/LucasNobrega/mapreduce/local"
	"github.com/LucasNobrega/mapreduce/memory"
)

func TestRunCountsWords(t *testing.T) {
	for _, workers := range []int{1, 3, 8} {
		for _, reduces := range []int{1, 4, 10} {
			t.Run(fmt.Sprintf("workers=%d/reduces=%d", workers, reduces), func(t *testing.T) {
				output := memory.NewOutput()
				cfg := local.Config{Input: memory.NewInput(lines...), Output: output, Reduces: reduces, Workers: workers}

				mustDo(t, local.Run(context.Background(), wordCount, cfg))

				assertCounts(t, wordCounts(t, output, reduces), referenceCounts(lines))
			})
		}
	}
}

func TestRunWithEmptyInputCommitsEmptyOutput(t *testing.T) {
	output := memory.NewOutput()
	cfg := local.Config{Input: memory.NewInput(), Output: output, Reduces: 3}

	mustDo(t, local.Run(context.Background(), wordCount, cfg))

	assertCounts(t, wordCounts(t, output, 3), map[string]int{})
}

func TestRunWithMoreReducesThanKeys(t *testing.T) {
	input := memory.NewInput([]mapreduce.KeyValue{{Key: "l0", Value: "cat dog cat"}})
	output := memory.NewOutput()
	cfg := local.Config{Input: input, Output: output, Reduces: 10}

	mustDo(t, local.Run(context.Background(), wordCount, cfg))

	assertCounts(t, wordCounts(t, output, 10), map[string]int{"cat": 2, "dog": 1})
}

func TestRunFinishesWhenAWorkerDiesMidTask(t *testing.T) {
	synctest.Test(t, runFinishesWhenAWorkerDiesMidTask)
}

func runFinishesWhenAWorkerDiesMidTask(t *testing.T) {
	output := memory.NewOutput()
	job := wordCount
	job.Map = dieOnFirstCall(countWords)
	cfg := local.Config{Input: memory.NewInput(lines...), Output: output, Reduces: 2, Workers: 3, TaskTimeout: time.Second}

	mustDo(t, local.Run(context.Background(), job, cfg))

	assertCounts(t, wordCounts(t, output, 2), referenceCounts(lines))
}

func TestRunReturnsAnErrorWhenEveryWorkerDies(t *testing.T) {
	synctest.Test(t, runReturnsAnErrorWhenEveryWorkerDies)
}

func runReturnsAnErrorWhenEveryWorkerDies(t *testing.T) {
	job := wordCount
	job.Map = alwaysDie
	cfg := local.Config{Input: memory.NewInput(lines...), Output: memory.NewOutput(), Reduces: 1, Workers: 2}

	if err := local.Run(context.Background(), job, cfg); err == nil {
		t.Fatal("Run = nil after every worker died, want an error")
	}
}

func TestRunStopsWhenTheContextIsCancelled(t *testing.T) {
	// Inside the bubble, a goroutine that Run leaves blocked fails the test.
	synctest.Test(t, runStopsWhenTheContextIsCancelled)
}

func runStopsWhenTheContextIsCancelled(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	job := wordCount
	job.Map = blockUntilReleased(started, release)
	cfg := local.Config{Input: memory.NewInput(lines...), Output: memory.NewOutput(), Reduces: 2, Workers: 3}
	ctx, cancel := context.WithCancel(context.Background())
	goroutinesBefore := runtime.NumGoroutine()

	done := make(chan error)
	go func() { done <- local.Run(ctx, job, cfg) }()
	<-started
	cancel()
	synctest.Wait() // everything that can react to the cancellation has
	select {
	case err := <-done:
		t.Fatalf("Run returned %v while Map was still running", err)
	default:
	}
	close(release) // Map can't be interrupted: Run returns once it does

	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("Run = %v, want context.Canceled", err)
	}
	synctest.Wait()
	if after := runtime.NumGoroutine(); after > goroutinesBefore {
		t.Fatalf("%d goroutines before Run, %d after: Run leaked some", goroutinesBefore, after)
	}
}

// A Map that watches ctx stops with it, so Run returns without waiting for it
// to finish or for its task to time out.
func TestRunReturnsAtOnceWhenAMapWatchesTheContext(t *testing.T) {
	synctest.Test(t, runReturnsAtOnceWhenAMapWatchesTheContext)
}

func runReturnsAtOnceWhenAMapWatchesTheContext(t *testing.T) {
	job := wordCount
	job.Map = waitForCancel
	cfg := local.Config{Input: memory.NewInput(lines...), Output: memory.NewOutput(), Reduces: 2, Workers: 3, TaskTimeout: time.Hour}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	start := time.Now()

	err := local.Run(ctx, job, cfg)

	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Run = %v, want context.DeadlineExceeded", err)
	}
	if took := time.Since(start); took != time.Minute {
		t.Fatalf("Run returned after %v, want the minute until ctx's deadline", took)
	}
}

func waitForCancel(ctx context.Context, key, value string, emit func(key, value string)) error {
	<-ctx.Done()
	return ctx.Err()
}

func TestRunReturnsTheErrorOfATaskThatKeepsFailing(t *testing.T) {
	job := wordCount
	job.Map = failingMap
	cfg := local.Config{Input: memory.NewInput(lines...), Output: memory.NewOutput(), Reduces: 1, MaxAttempts: 2}

	err := local.Run(context.Background(), job, cfg)

	if err == nil || !strings.Contains(err.Error(), "bad record") {
		t.Fatalf("Run = %v, want the task's error", err)
	}
}

func TestRunSurvivesAPanicInMap(t *testing.T) {
	job := wordCount
	job.Map = panickingMap
	cfg := local.Config{Input: memory.NewInput(lines...), Output: memory.NewOutput(), Reduces: 1, MaxAttempts: 2}

	err := local.Run(context.Background(), job, cfg)

	if err == nil || !strings.Contains(err.Error(), "map exploded") {
		t.Fatalf("Run = %v, want an error carrying the panic", err)
	}
}

func TestRunReturnsTheInputError(t *testing.T) {
	broken := errors.New("bucket not found")
	cfg := local.Config{Input: failingInput{err: broken}, Output: memory.NewOutput(), Reduces: 1}

	if err := local.Run(context.Background(), wordCount, cfg); !errors.Is(err, broken) {
		t.Fatalf("Run = %v, want %v", err, broken)
	}
}

func TestRunRejectsAnInvalidConfig(t *testing.T) {
	valid := local.Config{Input: memory.NewInput(), Output: memory.NewOutput(), Reduces: 1}
	cases := []struct {
		name string
		job  mapreduce.Job
		cfg  local.Config
	}{
		{"no input", wordCount, withInput(valid, nil)},
		{"no output", wordCount, withOutput(valid, nil)},
		{"no reduces", wordCount, withReduces(valid, 0)},
		{"negative workers", wordCount, withWorkers(valid, -1)},
		{"negative timeout", wordCount, withTimeout(valid, -time.Second)},
		{"no map", mapreduce.Job{Reduce: countValues}, valid},
		{"no reduce", mapreduce.Job{Map: countWords}, valid},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := local.Run(context.Background(), tc.job, tc.cfg); err == nil {
				t.Fatalf("Run with %s: got no error", tc.name)
			}
		})
	}
}

// dieOnFirstCall wraps a MapFunc so that the first call ends its goroutine
// without returning, like a worker that crashes mid-task.
func dieOnFirstCall(m mapreduce.MapFunc) mapreduce.MapFunc {
	var died atomic.Bool
	return func(ctx context.Context, key, value string, emit func(key, value string)) error {
		if died.CompareAndSwap(false, true) {
			runtime.Goexit()
		}
		return m(ctx, key, value, emit)
	}
}

func alwaysDie(ctx context.Context, key, value string, emit func(key, value string)) error {
	runtime.Goexit()
	return nil
}

// blockUntilReleased signals started on its first call, then waits for release.
func blockUntilReleased(started, release chan struct{}) mapreduce.MapFunc {
	var once atomic.Bool
	return func(ctx context.Context, key, value string, emit func(key, value string)) error {
		if once.CompareAndSwap(false, true) {
			close(started)
		}
		<-release
		return nil
	}
}
