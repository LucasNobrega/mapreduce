package cluster

import (
	"context"
	"errors"
	"fmt"
	"net"
	"time"

	"github.com/LucasNobrega/mapreduce/internal/coordinator"
	"github.com/LucasNobrega/mapreduce/internal/remote"
)

// RunCoordinator hands out the job's tasks to workers that connect to
// cfg.Listener, until the job ends or ctx does. After the job ends it keeps
// telling workers to exit for cfg.Linger, then returns: nil after success, or
// the error of the task that failed too often. If ctx ends first, it returns
// ctx's error. It closes the listener before returning.
func RunCoordinator(ctx context.Context, cfg CoordinatorConfig) error {
	if err := cfg.check(); err != nil {
		closeListener(cfg.Listener)
		return err
	}
	c, err := newCoordinator(cfg)
	if err != nil {
		closeListener(cfg.Listener)
		return err
	}

	serveCtx, stopServing := context.WithCancel(ctx)
	defer stopServing()
	served := make(chan error, 1)
	go serve(serveCtx, cfg.Listener, c, served)

	select {
	case <-c.Done():
		linger(ctx, cfg.linger())
		stopServing()
		return errors.Join(c.Err(), <-served) // Serve returns nil when stopped on purpose
	case <-ctx.Done():
		return errors.Join(ctx.Err(), <-served) // serving stops too: its context ends with ctx
	case err := <-served:
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return fmt.Errorf("cluster: serving workers: %w", err)
	}
}

func newCoordinator(cfg CoordinatorConfig) (*coordinator.Coordinator, error) {
	splits, err := cfg.Input.Splits()
	if err != nil {
		return nil, err
	}
	return coordinator.New(splits, cfg.Reduces, cfg.coordinatorOptions())
}

// serve answers workers until ctx ends, and sends what remote.Serve returned.
func serve(ctx context.Context, l net.Listener, c *coordinator.Coordinator, served chan<- error) {
	served <- remote.Serve(ctx, l, c)
}

// linger waits for d, or until ctx ends, while workers are still answered.
func linger(ctx context.Context, d time.Duration) {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-ctx.Done():
	}
}

// closeListener closes a listener RunCoordinator won't serve on. Its error
// changes nothing: RunCoordinator is already returning one.
func closeListener(l net.Listener) {
	if l != nil {
		_ = l.Close()
	}
}
