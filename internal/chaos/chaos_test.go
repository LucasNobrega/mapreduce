package chaos_test

import (
	"bytes"
	"context"
	"flag"
	"fmt"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"

	"github.com/LucasNobrega/mapreduce"
	"github.com/LucasNobrega/mapreduce/internal/coordinator"
	"github.com/LucasNobrega/mapreduce/internal/fault"
)

// The chaos test runs a job many times, each round with a shape and a fault
// mix drawn from its seed, and checks that the output is byte for byte the
// output of the same job with one worker and no faults. Rounds run on fake
// time (testing/synctest), so timeouts cost nothing and a deadlock panics.
//
//	go test ./internal/chaos -rounds=1000         more rounds
//	go test ./internal/chaos -seed=N -rounds=1    replay one round

var (
	firstSeed = flag.Uint64("seed", 0, "seed of the first round; round i uses seed+i (default: from the clock)")
	rounds    = flag.Int("rounds", 50, "how many rounds to run")
)

const (
	taskTimeout = time.Second
	deadline    = time.Hour // of fake time: a round still running then is a livelock
)

func TestChaos(t *testing.T) {
	seed := startingSeed()
	for i := range *rounds {
		r := newRound(seed + uint64(i))
		t.Run(fmt.Sprintf("seed=%d", r.seed), r.run)
	}
}

// A seed is only worth printing if it replays the round: same deaths, same
// duplicate completions, same time on the fake clock.
func TestASeedReplaysItsRound(t *testing.T) {
	seed := startingSeed()
	for i := range 20 {
		r := newRound(seed + uint64(i))
		t.Run(fmt.Sprintf("seed=%d", r.seed), r.replay)
	}
}

func startingSeed() uint64 {
	if *firstSeed != 0 {
		return *firstSeed
	}
	return uint64(time.Now().UnixNano())
}

func (r round) run(t *testing.T) {
	synctest.Test(t, r.check)
}

// check runs the round twice, once cleanly and once under faults, and
// compares what the two produced.
func (r round) check(t *testing.T) {
	defer r.explainFailure(t)
	dir := t.TempDir()
	input := newInput(t, r, dir)

	want, _ := r.runJob(t, input, r.newSink(t, filepath.Join(dir, "reference")), 1, fault.Rates{})
	got, stats := r.runJob(t, input, r.newSink(t, filepath.Join(dir, "chaos")), r.workers, r.faults)

	for task := range want {
		if !bytes.Equal(got[task], want[task]) {
			t.Errorf("reduce task %d:\n got  %q\n want %q", task, got[task], want[task])
		}
	}
	t.Logf("%v", stats)
}

func (r round) replay(t *testing.T) {
	synctest.Test(t, r.checkReplay)
}

// checkReplay runs the round's faulty run twice and compares what happened.
func (r round) checkReplay(t *testing.T) {
	defer r.explainFailure(t)
	dir := t.TempDir()
	input := newInput(t, r, dir)

	_, first := r.runJob(t, input, r.newSink(t, filepath.Join(dir, "first")), r.workers, r.faults)
	_, second := r.runJob(t, input, r.newSink(t, filepath.Join(dir, "second")), r.workers, r.faults)

	if first != second {
		t.Fatalf("the same seed ran differently:\n first  %v\n second %v", first, second)
	}
}

// runJob runs the round's job with workers slots and the given faults, and
// returns each reduce task's output and what happened along the way.
func (r round) runJob(t *testing.T, input mapreduce.Input, out sink, workers int, faults fault.Rates) ([][]byte, runStats) {
	t.Helper()
	splits, err := input.Splits()
	mustDo(t, err)
	c, err := coordinator.New(splits, r.reduces, coordinator.Options{TaskTimeout: taskTimeout, MaxAttempts: 1000})
	mustDo(t, err)
	client := newCountingClient(c)
	shuffle, output := out.plugins()
	s := &supervisor{seed: r.seed, faults: faults, client: client, input: input, shuffle: shuffle, output: output}

	start := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), deadline)
	defer cancel()
	for slot, err := range s.run(ctx, workers) {
		if err != nil {
			t.Fatalf("slot %d ended with: %v", slot, err)
		}
	}

	assertOver(t, c)
	results, err := out.results(r.reduces)
	mustDo(t, err)
	mustDo(t, out.cleanUp(r.reduces))
	return results, runStats{deaths: s.deaths.Load(), completedTwice: client.completedTwice(), fakeTime: time.Since(start)}
}

func (r round) newSink(t *testing.T, dir string) sink {
	if r.files {
		return newFileSink(t, dir)
	}
	return newMemorySink()
}

func (r round) explainFailure(t *testing.T) {
	if t.Failed() {
		t.Logf("round: %v\nreplay: go test ./internal/chaos -run TestChaos -seed=%d -rounds=1", r, r.seed)
	}
}

func assertOver(t *testing.T, c *coordinator.Coordinator) {
	t.Helper()
	select {
	case <-c.Done():
		mustDo(t, c.Err())
	default:
		t.Fatal("every worker exited, and the job isn't over")
	}
}

func mustDo(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
