// Package fault makes a worker's calls fail on purpose, for chaos tests.
//
// An Injector wraps one worker's coordinator client, shuffle and output, and
// injects faults into the calls through them at the chances its Rates give. A
// worker's effects on the rest of the system all pass through those three, so
// killing it is a matter of making them go silent together: from the kill on,
// every call fails with ErrKilled without reaching the real thing, and even
// Abort does nothing, because a crashed process runs no cleanup.
//
// Each Injector draws from its own random stream, so a worker's sequence of
// faults is the same in every run with the same seed and stream.
package fault

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"github.com/LucasNobrega/mapreduce/internal/worker"
)

var (
	// ErrInjected marks every fault an Injector makes up.
	ErrInjected = errors.New("injected fault")

	// ErrKilled is what every call returns once the worker is dead.
	ErrKilled = errors.New("worker killed by fault injection")
)

// Injector injects faults into the calls of one worker.
type Injector struct {
	rates Rates
	dead  atomic.Bool

	mu  sync.Mutex
	rng *rand.Rand
}

// New returns an Injector whose faults are drawn from the stream (seed, stream).
// Give each worker of a run the same seed and a stream of its own.
func New(rates Rates, seed, stream uint64) *Injector {
	return &Injector{rates: rates, rng: rand.New(rand.NewPCG(seed, stream))}
}

// Dead reports whether the worker has been killed.
func (f *Injector) Dead() bool {
	return f.dead.Load()
}

// beforeCall delays or drops a call to the coordinator, or refuses it if the
// worker is dead.
func (f *Injector) beforeCall(ctx context.Context, call string) error {
	if f.Dead() {
		return ErrKilled
	}
	if err := f.delay(ctx); err != nil {
		return err
	}
	if f.happens(f.rates.DropRequest) {
		return lost(call)
	}
	return nil
}

// afterCall drops the reply of a call that the coordinator handled.
func (f *Injector) afterCall(call string, err error) error {
	if err == nil && f.happens(f.rates.DropReply) {
		return lost("reply to " + call)
	}
	return err
}

// beforeWrite kills the worker at a write, or fails the write.
func (f *Injector) beforeWrite() error {
	if f.killIf(f.rates.KillMidWrite) {
		return ErrKilled
	}
	if f.happens(f.rates.WriteError) {
		return fmt.Errorf("%w: write failed", ErrInjected)
	}
	return nil
}

// alive returns ErrKilled if the worker is dead.
func (f *Injector) alive() error {
	if f.Dead() {
		return ErrKilled
	}
	return nil
}

// killIf kills the worker with chance p, and reports whether it is dead.
func (f *Injector) killIf(p float64) bool {
	if f.happens(p) {
		f.dead.Store(true)
	}
	return f.Dead()
}

// delay waits, with the chance Rates.Delay, a random time below MaxDelay, or
// until ctx ends.
func (f *Injector) delay(ctx context.Context) error {
	if f.rates.MaxDelay <= 0 || !f.happens(f.rates.Delay) {
		return nil
	}
	timer := time.NewTimer(f.randomDuration(f.rates.MaxDelay))
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// happens reports whether something with chance p happens this time. A
// chance of zero draws nothing from the stream.
func (f *Injector) happens(p float64) bool {
	if p <= 0 {
		return false
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.rng.Float64() < p
}

func (f *Injector) randomDuration(below time.Duration) time.Duration {
	f.mu.Lock()
	defer f.mu.Unlock()
	return time.Duration(f.rng.Int64N(int64(below)))
}

// lost is the error of a call or a reply lost on the way: the worker retries it.
func lost(what string) error {
	return fmt.Errorf("%w: %s lost: %w", ErrInjected, what, worker.ErrUnreachable)
}
