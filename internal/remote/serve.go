// Package remote lets workers reach a coordinator in another process, with
// net/rpc over TCP. Serve answers on the coordinator's side; Client is the
// worker's side and implements worker.CoordinatorClient.
package remote

import (
	"context"
	"net"
	"net/rpc"

	"github.com/LucasNobrega/mapreduce/internal/coordinator"
)

// serviceName prefixes every method name on the wire, as in "Coordinator.RequestTask".
const serviceName = "Coordinator"

// Serve answers workers' calls on l until ctx ends. Workers must present the
// coordinator's job ID, which they learn from their first reply. Then it closes l and every
// open connection, waits for them, and returns nil. Any other error comes from
// accepting connections.
func Serve(ctx context.Context, l net.Listener, c *coordinator.Coordinator) error {
	server := rpc.NewServer()
	if err := server.RegisterName(serviceName, &handler{coordinator: c, jobID: c.JobID()}); err != nil {
		return err
	}
	conns := newConnections(l)
	stop := context.AfterFunc(ctx, conns.closeAll)
	defer stop()

	err := acceptAll(l, server, conns)

	conns.closeAll()
	conns.wait()
	if ctx.Err() != nil {
		return nil // stopped on purpose; the accept error only says the listener closed
	}
	return err
}

// acceptAll serves every connection l accepts, until accepting fails.
// ponytail: any accept error stops the server; net/http retries temporary ones with backoff, add that if they show up.
func acceptAll(l net.Listener, server *rpc.Server, conns *connections) error {
	for {
		conn, err := l.Accept()
		if err != nil {
			return err
		}
		conns.serve(server, conn)
	}
}
