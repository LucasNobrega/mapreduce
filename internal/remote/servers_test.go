package remote_test

import (
	"context"
	"net"
	"sync"
	"testing"

	"github.com/LucasNobrega/mapreduce/internal/coordinator"
	"github.com/LucasNobrega/mapreduce/internal/remote"
)

// server is a remote.Serve running in the background for one test.
type server struct {
	addr     string
	cancel   context.CancelFunc
	served   chan error
	stopOnce sync.Once
}

func startServer(t *testing.T, c *coordinator.Coordinator) *server {
	t.Helper()
	return startServerAt(t, "127.0.0.1:0", c)
}

// startServerAt serves c on addr until the test ends or stop is called.
func startServerAt(t *testing.T, addr string, c *coordinator.Coordinator) *server {
	t.Helper()
	l, err := net.Listen("tcp", addr)
	mustDo(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	s := &server{addr: l.Addr().String(), cancel: cancel, served: make(chan error, 1)}
	go s.run(ctx, l, c)
	t.Cleanup(func() { s.stop(t) })
	return s
}

func (s *server) run(ctx context.Context, l net.Listener, c *coordinator.Coordinator) {
	s.served <- remote.Serve(ctx, l, c)
}

// stop cancels Serve's context and waits for it to return nil.
func (s *server) stop(t *testing.T) {
	t.Helper()
	s.stopOnce.Do(s.cancel)
	if err, ok := <-s.served; ok {
		close(s.served)
		mustDo(t, err)
	}
}

// silent accepts connections and never answers on them, like a machine that
// hung without closing its connections.
type silent struct {
	addr     string
	listener net.Listener
	accepted chan struct{} // closed when the accept loop has ended
	held     []net.Conn
}

func silentServer(t *testing.T) *silent {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	mustDo(t, err)
	s := &silent{addr: l.Addr().String(), listener: l, accepted: make(chan struct{})}
	go s.acceptAll()
	t.Cleanup(s.close)
	return s
}

func (s *silent) acceptAll() {
	defer close(s.accepted)
	for {
		conn, err := s.listener.Accept()
		if err != nil {
			return
		}
		s.held = append(s.held, conn)
	}
}

// stopListening frees the address but keeps the accepted connections open and silent.
func (s *silent) stopListening() {
	_ = s.listener.Close()
	<-s.accepted
}

func (s *silent) close() {
	s.stopListening()
	for _, conn := range s.held {
		_ = conn.Close()
	}
}

// unusedAddress returns a local address nobody is listening on.
func unusedAddress(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	mustDo(t, err)
	addr := l.Addr().String()
	mustDo(t, l.Close())
	return addr
}
