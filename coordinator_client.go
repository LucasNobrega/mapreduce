package mapreduce

import "context"

// coordinatorClient is the worker's view of the coordinator, whether it is
// called in the same process or over the network.
type coordinatorClient interface {
	requestTask(ctx context.Context) (assignment, error)
	reportCompletion(ctx context.Context, done completion) error
	reportFailure(ctx context.Context, f failure) error
}

// localClient calls a coordinator directly, for tests and single-process jobs.
type localClient struct {
	c *coordinator
}

func (l localClient) requestTask(ctx context.Context) (assignment, error) {
	if err := ctx.Err(); err != nil {
		return assignment{}, err
	}
	return l.c.requestTask(), nil
}

func (l localClient) reportCompletion(ctx context.Context, done completion) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return l.c.reportCompletion(done)
}

func (l localClient) reportFailure(ctx context.Context, f failure) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return l.c.reportFailure(f)
}
