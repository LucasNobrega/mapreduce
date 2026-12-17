package worker

import (
	"context"
	"fmt"
	"log/slog"
	"time"
)

const (
	defaultRetryFor = 10 * time.Second
	firstBackoff    = 50 * time.Millisecond
	maxBackoff      = time.Second
)

// retry paces the tries of one call to an unreachable coordinator: waits that
// start at firstBackoff and double up to maxBackoff, each with up to 50%
// random jitter, until retryFor has passed since the first failure.
type retry struct {
	retryFor time.Duration
	giveUpAt time.Time // zero until the first failure
	backoff  time.Duration
	jitter   func(n time.Duration) time.Duration // a random duration in [0, n)
	log      *slog.Logger
}

func newRetry(retryFor time.Duration, jitter func(time.Duration) time.Duration, log *slog.Logger) *retry {
	if retryFor == 0 {
		retryFor = defaultRetryFor
	}
	return &retry{retryFor: retryFor, backoff: firstBackoff, jitter: jitter, log: log}
}

// wait is called after a try failed with err. It waits before the next try
// and returns nil, or returns the error to give up with: err once retryFor has
// passed, or ctx's error if ctx ends first.
func (r *retry) wait(ctx context.Context, err error) error {
	if r.giveUpAt.IsZero() {
		r.giveUpAt = time.Now().Add(r.retryFor)
	}
	if !time.Now().Before(r.giveUpAt) {
		return fmt.Errorf("gave up after %v: %w", r.retryFor, err)
	}

	pause := r.backoff + r.jitter(r.backoff/2+1)
	r.backoff = min(2*r.backoff, maxBackoff)
	r.log.Warn("coordinator unreachable, retrying", "error", err, "wait", pause)

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(pause):
		return nil
	}
}
