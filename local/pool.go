package local

import (
	"context"
	"sync"

	"github.com/LucasNobrega/mapreduce/internal/worker"
)

// pool runs workers in goroutines and remembers the first error one returns.
// A worker that fails stops the others, like errgroup.
type pool struct {
	wg     sync.WaitGroup
	exited chan struct{} // closed once every worker goroutine has returned

	mu  sync.Mutex
	err error
}

// startPool runs each worker in its own goroutine until ctx ends. The first
// worker to fail calls stop.
func startPool(ctx context.Context, stop context.CancelFunc, workers []*worker.Worker) *pool {
	p := &pool{exited: make(chan struct{})}
	for _, w := range workers {
		p.wg.Go(func() {
			if err := w.Run(ctx); err != nil {
				p.fail(err)
				stop()
			}
		})
	}
	go p.closeWhenAllExit()
	return p
}

func (p *pool) closeWhenAllExit() {
	p.wg.Wait()
	close(p.exited)
}

// allExited returns a channel that is closed once every worker has returned.
func (p *pool) allExited() <-chan struct{} {
	return p.exited
}

// wait blocks until every worker has returned.
func (p *pool) wait() {
	<-p.exited
}

// fail keeps the first error: the later ones are usually the others being stopped.
func (p *pool) fail(err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.err == nil {
		p.err = err
	}
}

func (p *pool) firstErr() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.err
}
