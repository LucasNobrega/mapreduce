package worker_test

import (
	"context"
	"net"
	"testing"

	"github.com/LucasNobrega/mapreduce/internal/coordinator"
	"github.com/LucasNobrega/mapreduce/internal/remote"
	"github.com/LucasNobrega/mapreduce/internal/worker"
)

// transport connects a worker to a coordinator: directly, or over the network.
// The end-to-end tests run once per transport.
type transport struct {
	name    string
	connect func(t *testing.T, c *coordinator.Coordinator) worker.CoordinatorClient
}

var transports = []transport{
	{"direct", direct},
	{"rpc", overRPC},
}

func direct(t *testing.T, c *coordinator.Coordinator) worker.CoordinatorClient {
	return worker.LocalClient{Coordinator: c}
}

// overRPC serves c on a free local port until the test ends, and returns a
// client for it.
func overRPC(t *testing.T, c *coordinator.Coordinator) worker.CoordinatorClient {
	t.Helper()
	addr := serve(t, c)
	client := &remote.Client{Addr: addr}
	t.Cleanup(func() { mustDo(t, client.Close()) })
	return client
}

// serve runs remote.Serve for c until the test ends, and returns its address.
func serve(t *testing.T, c *coordinator.Coordinator) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	mustDo(t, err)
	ctx, stop := context.WithCancel(context.Background())
	served := make(chan error, 1)
	go func() { served <- remote.Serve(ctx, l, c) }()
	t.Cleanup(func() {
		stop()
		mustDo(t, <-served)
	})
	return l.Addr().String()
}
