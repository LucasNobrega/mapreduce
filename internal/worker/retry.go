package worker

import (
	"context"
	"fmt"
	"math/rand/v2"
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
}

func newRetry(retryFor time.Duration) *retry {
	if retryFor == 0 {
		retryFor = defaultRetryFor
	}
	return &retry{retryFor: retryFor, backoff: firstBackoff}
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

	pause := r.backoff + rand.N(r.backoff/2+1)
	r.backoff = min(2*r.backoff, maxBackoff)

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(pause):
		return nil
	}
}
