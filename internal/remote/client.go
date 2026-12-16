package remote

import (
	"context"
	"fmt"
	"net"
	"net/rpc"
	"sync"
	"time"

	"github.com/LucasNobrega/mapreduce/internal/coordinator"
	"github.com/LucasNobrega/mapreduce/internal/worker"
)

const defaultCallTimeout = 5 * time.Second

// Client calls a coordinator served by Serve. It dials on first use and dials
// again after the connection breaks. It is safe for concurrent use.
//
// A call that fails on the network returns an error wrapping
// worker.ErrUnreachable. A call the coordinator turns down returns the
// coordinator's error, and a call whose ctx ends returns ctx's error.
type Client struct {
	Addr string

	// CallTimeout bounds each call, dialling included (default 5s). Without it
	// a coordinator machine that vanished without closing its connections
	// would leave the call waiting forever.
	CallTimeout time.Duration

	mu    sync.Mutex
	conn  *rpc.Client // nil until dialled, and again after it broke
	jobID string      // learnt from the first reply; sent with every call after it
}

func (c *Client) RequestTask(ctx context.Context, worker string) (coordinator.Assignment, error) {
	reply, err := call[Envelope[coordinator.Assignment]](ctx, c, "RequestTask", envelope(c, worker))
	if err != nil {
		return coordinator.Assignment{}, err
	}
	c.learnJob(reply.JobID)
	return reply.Body, nil
}

func (c *Client) ReportCompletion(ctx context.Context, done coordinator.Completion) error {
	_, err := call[struct{}](ctx, c, "ReportCompletion", envelope(c, done))
	return err
}

func (c *Client) ReportFailure(ctx context.Context, f coordinator.Failure) error {
	_, err := call[struct{}](ctx, c, "ReportFailure", envelope(c, f))
	return err
}

// Close closes the connection, if one is open. The client can still be used:
// the next call dials again.
func (c *Client) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.conn == nil {
		return nil
	}
	err := c.conn.Close()
	c.conn = nil
	return err
}

// call makes one RPC and waits for its reply, ctx, or the call timeout.
//
// The reply is decoded into a fresh value on every call: gob leaves zero
// fields out of a message, so a reused reply would keep the previous call's
// values. And the reply is read only once the call is done, because after a
// timeout net/rpc may still write into it.
func call[Reply, Args any](ctx context.Context, c *Client, method string, args Args) (Reply, error) {
	var none Reply
	conn, err := c.connection(ctx)
	if err != nil {
		return none, err
	}
	reply := new(Reply)
	pending := conn.Go(serviceName+"."+method, args, reply, make(chan *rpc.Call, 1))
	timeout := time.NewTimer(c.callTimeout())
	defer timeout.Stop()

	select {
	case <-pending.Done:
		if err := c.checkReply(conn, pending.Error); err != nil {
			return none, err
		}
		return *reply, nil
	case <-ctx.Done():
		return none, ctx.Err()
	case <-timeout.C:
		c.drop(conn) // it may be dead; the next call dials again
		return none, fmt.Errorf("%w: no reply to %s within %v", worker.ErrUnreachable, method, c.callTimeout())
	}
}

// connection returns the open connection, dialling one if there is none.
func (c *Client) connection(ctx context.Context) (*rpc.Client, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.conn != nil {
		return c.conn, nil
	}

	dialer := net.Dialer{Timeout: c.callTimeout()}
	netConn, err := dialer.DialContext(ctx, "tcp", c.Addr)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, fmt.Errorf("%w: %w", worker.ErrUnreachable, err)
	}
	c.conn = rpc.NewClient(netConn)
	return c.conn, nil
}

// checkReply sorts a finished call's error: nil, the coordinator turning the
// call down, or a broken connection, which is dropped so the next call dials
// again.
func (c *Client) checkReply(conn *rpc.Client, err error) error {
	if err == nil {
		return nil
	}
	if _, rejected := err.(rpc.ServerError); rejected {
		return err
	}
	c.drop(conn)
	return fmt.Errorf("%w: %w", worker.ErrUnreachable, err)
}

// drop closes conn and forgets it, unless another call already replaced it.
func (c *Client) drop(conn *rpc.Client) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.conn == conn {
		_ = c.conn.Close() // it is being thrown away: a close error changes nothing
		c.conn = nil
	}
}

func (c *Client) callTimeout() time.Duration {
	if c.CallTimeout == 0 {
		return defaultCallTimeout
	}
	return c.CallTimeout
}

// envelope wraps a call's arguments with the job this client works for.
func envelope[T any](c *Client, body T) Envelope[T] {
	c.mu.Lock()
	defer c.mu.Unlock()
	return Envelope[T]{JobID: c.jobID, Body: body}
}

// learnJob remembers the job of the coordinator's first reply. Later replies
// can't name another job: the coordinator refuses calls for another job.
func (c *Client) learnJob(jobID string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.jobID == "" {
		c.jobID = jobID
	}
}
