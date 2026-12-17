package remote

import (
	"net"
	"net/rpc"
	"sync"
)

// connections tracks the listener and the connections a server has open, so
// that stopping the server can close them all and wait for their goroutines.
type connections struct {
	listener net.Listener
	serving  sync.WaitGroup

	mu     sync.Mutex
	open   map[net.Conn]bool
	closed bool
}

func newConnections(l net.Listener) *connections {
	return &connections{listener: l, open: make(map[net.Conn]bool)}
}

// serve answers calls on conn in a new goroutine, or closes conn at once if
// the server is stopping.
func (cs *connections) serve(server *rpc.Server, conn net.Conn) {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	if cs.closed {
		_ = conn.Close() // the server is stopping: refuse the connection
		return
	}
	cs.open[conn] = true
	cs.serving.Add(1)
	go cs.serveConn(server, conn)
}

// serveConn answers calls on conn until the connection ends (ServeConn closes
// it), then forgets it.
func (cs *connections) serveConn(server *rpc.Server, conn net.Conn) {
	defer cs.serving.Done()
	server.ServeConn(conn)

	cs.mu.Lock()
	defer cs.mu.Unlock()
	delete(cs.open, conn)
}

// closeAll closes the listener and every open connection. It is safe to call
// more than once.
func (cs *connections) closeAll() {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	if cs.closed {
		return
	}
	cs.closed = true
	// Close errors are dropped: the server is stopping either way, and the
	// goroutines serving these connections end when their reads fail.
	_ = cs.listener.Close()
	for conn := range cs.open {
		_ = conn.Close()
	}
}

// wait blocks until every connection's goroutine has returned.
func (cs *connections) wait() {
	cs.serving.Wait()
}
