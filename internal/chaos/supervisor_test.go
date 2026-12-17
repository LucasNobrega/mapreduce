package chaos_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"github.com/LucasNobrega/mapreduce"
	"github.com/LucasNobrega/mapreduce/internal/fault"
	"github.com/LucasNobrega/mapreduce/internal/worker"
)

// maxGenerations bounds how many workers one slot starts, so a round whose
// workers keep dying fails instead of running forever.
const maxGenerations = 100

// jitterStreams offsets the workers' jitter streams from their fault streams.
const jitterStreams = 1 << 32

// supervisor keeps a run's workers going. Each slot runs one worker at a
// time, and starts a new one whenever its worker dies: killed, or given up on
// a coordinator it couldn't reach.
type supervisor struct {
	seed    uint64
	faults  fault.Rates
	client  worker.CoordinatorClient
	input   mapreduce.Input
	shuffle mapreduce.Shuffle
	output  mapreduce.Output

	deaths atomic.Int64 // workers that died and were replaced
}

// run runs the slots until each one's worker is told to exit, and returns
// what each slot ended with.
func (s *supervisor) run(ctx context.Context, slots int) []error {
	var wg sync.WaitGroup
	errs := make([]error, slots)
	for i := range errs {
		wg.Go(func() { errs[i] = s.keepRunning(ctx, i) })
	}
	wg.Wait()
	return errs
}

// keepRunning runs workers in slot one after another, until one of them
// returns for a reason other than dying. Slots start a millisecond apart:
// workers that started at the same instant would race for the first tasks,
// and a seed couldn't say which one wins.
func (s *supervisor) keepRunning(ctx context.Context, slot int) error {
	time.Sleep(time.Duration(slot) * time.Millisecond)
	for generation := range maxGenerations {
		err := s.newWorker(slot, generation).Run(ctx)
		if !errors.Is(err, fault.ErrKilled) && !errors.Is(err, worker.ErrUnreachable) {
			return err
		}
		s.deaths.Add(1)
	}
	return fmt.Errorf("slot %d: %d workers in a row died", slot, maxGenerations)
}

// newWorker starts a worker whose faults and jitter come from streams of its
// own, numbered by slot and generation, so a seed gives each one the same.
func (s *supervisor) newWorker(slot, generation int) *worker.Worker {
	stream := uint64(slot*maxGenerations + generation)
	f := fault.New(s.faults, s.seed, stream)
	return &worker.Worker{
		Coordinator: f.Client(s.client),
		Job:         index,
		Input:       s.input,
		Shuffle:     f.Shuffle(s.shuffle),
		Output:      f.Output(s.output),
		ID:          fmt.Sprintf("slot%d-gen%d", slot, generation),
		Rand:        rand.New(rand.NewPCG(s.seed, stream+jitterStreams)),
	}
}
