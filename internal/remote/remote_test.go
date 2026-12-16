package remote_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/LucasNobrega/mapreduce/internal/coordinator"
	"github.com/LucasNobrega/mapreduce/internal/logtest"
	"github.com/LucasNobrega/mapreduce/internal/remote"
	"github.com/LucasNobrega/mapreduce/internal/worker"
)

func TestClientGetsATaskFromTheServer(t *testing.T) {
	c := newCoordinator(t, 1, 2)
	client := newClient(t, startServer(t, c).addr)

	a, err := client.RequestTask(context.Background(), "w")

	mustDo(t, err)
	if a.Kind != coordinator.MapTask || a.Task != 0 || a.Split != "s0" || a.NReduce != 2 {
		t.Fatalf("got %+v, want map task 0 of split s0 for 2 reduces", a)
	}
}

func TestReportsReachTheCoordinator(t *testing.T) {
	c := newCoordinator(t, 1, 1)
	client := newClient(t, startServer(t, c).addr)
	ctx := context.Background()

	first := mustRequest(t, client)
	mustDo(t, client.ReportFailure(ctx, coordinator.Failure{Kind: first.Kind, Task: first.Task, Attempt: first.Attempt, Err: "boom"}))
	second := mustRequest(t, client)
	mustDo(t, client.ReportCompletion(ctx, coordinator.Completion{Kind: second.Kind, Task: second.Task, Attempt: second.Attempt, Location: "loc-0"}))
	reduce := mustRequest(t, client)

	if second.Kind != coordinator.MapTask || second.Attempt != 1 {
		t.Fatalf("after a failure got %+v, want map task 0 again, attempt 1", second)
	}
	if reduce.Kind != coordinator.ReduceTask || len(reduce.Locations) != 1 || reduce.Locations[0] != "loc-0" {
		t.Fatalf("after the completion got %+v, want reduce task 0 reading loc-0", reduce)
	}
}

// gob leaves zero fields out of the message, so decoding into a struct that
// still holds the previous reply would keep the old values.
func TestARepliedZeroIsNotLeftOverFromThePreviousReply(t *testing.T) {
	c := newCoordinator(t, 8, 1)
	client := newClient(t, startServer(t, c).addr)
	var last coordinator.Assignment
	for range 8 {
		last = mustRequest(t, client) // map tasks 0 to 7
	}
	mustDo(t, client.ReportFailure(context.Background(), coordinator.Failure{Kind: coordinator.MapTask, Task: 0, Attempt: 0, Err: "boom"}))

	again := mustRequest(t, client)

	if last.Task != 7 || again.Task != 0 || again.Split != "s0" {
		t.Fatalf("got task %d, then task %d of split %q; want 7, then 0 of s0", last.Task, again.Task, again.Split)
	}
}

func TestARejectedReportIsNotUnreachable(t *testing.T) {
	c := newCoordinator(t, 1, 1)
	client := newClient(t, startServer(t, c).addr)

	err := client.ReportCompletion(context.Background(), coordinator.Completion{Kind: coordinator.MapTask, Task: 5, Location: "loc"})

	if err == nil || errors.Is(err, worker.ErrUnreachable) {
		t.Fatalf("report of a task that doesn't exist = %v, want the coordinator's rejection", err)
	}
}

func TestClientWithNoServerIsUnreachable(t *testing.T) {
	client := newClient(t, unusedAddress(t))

	if _, err := client.RequestTask(context.Background(), "w"); !errors.Is(err, worker.ErrUnreachable) {
		t.Fatalf("request = %v, want ErrUnreachable", err)
	}
}

func TestServeStopsWhenItsContextEndsAndFreesThePort(t *testing.T) {
	s := startServer(t, newCoordinator(t, 1, 1))
	client := newClient(t, s.addr)
	mustRequest(t, client) // the connection is open

	s.stop(t)

	l, err := net.Listen("tcp", s.addr)
	if err != nil {
		t.Fatalf("port still taken after Serve returned: %v", err)
	}
	mustDo(t, l.Close())
	if _, err := client.RequestTask(context.Background(), "w"); !errors.Is(err, worker.ErrUnreachable) {
		t.Fatalf("request after the server stopped = %v, want ErrUnreachable", err)
	}
}

// The same job served again (after its listener failed, say): its workers carry on.
func TestClientReconnectsWhenTheServerComesBack(t *testing.T) {
	c := newCoordinator(t, 2, 1)
	s := startServer(t, c)
	client := newClient(t, s.addr)
	mustRequest(t, client) // map task 0
	s.stop(t)

	startServerAt(t, s.addr, c)

	if err := requestPastStaleConnection(client); err != nil {
		t.Fatalf("request after the restart = %v, want map task 1", err)
	}
}

func TestCallTimesOutWhenTheServerNeverAnswers(t *testing.T) {
	client := newClient(t, silentServer(t).addr)
	client.CallTimeout = 100 * time.Millisecond
	start := time.Now()

	_, err := client.RequestTask(context.Background(), "w")

	if !errors.Is(err, worker.ErrUnreachable) {
		t.Fatalf("request = %v, want ErrUnreachable", err)
	}
	if took := time.Since(start); took > 2*time.Second {
		t.Fatalf("gave up after %v, want about 100ms", took)
	}
}

// After a call times out, the connection may be dead: the next call must not
// wait on it again.
func TestClientDialsAgainAfterACallTimesOut(t *testing.T) {
	hung := silentServer(t)
	client := newClient(t, hung.addr)
	client.CallTimeout = 100 * time.Millisecond
	if _, err := client.RequestTask(context.Background(), "w"); !errors.Is(err, worker.ErrUnreachable) {
		t.Fatalf("request to a hung server = %v, want ErrUnreachable", err)
	}
	hung.stopListening()

	startServerAt(t, hung.addr, newCoordinator(t, 1, 1)) // a new coordinator takes the address over

	if a := mustRequest(t, client); a.Kind != coordinator.MapTask {
		t.Fatalf("got %+v from the new server, want a map task", a)
	}
}

func TestCallReturnsTheContextErrorWhenItEnds(t *testing.T) {
	client := newClient(t, silentServer(t).addr)
	client.CallTimeout = time.Minute
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	_, err := client.RequestTask(ctx, "w")

	if !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, worker.ErrUnreachable) {
		t.Fatalf("request = %v, want context.DeadlineExceeded and not ErrUnreachable", err)
	}
}

func TestClientIsSafeForConcurrentUse(t *testing.T) {
	const n = 20
	c := newCoordinator(t, n, 1)
	client := newClient(t, startServer(t, c).addr)

	tasks := make([]int, n)
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() {
			var a coordinator.Assignment
			a, errs[i] = client.RequestTask(context.Background(), "w")
			tasks[i] = a.Task
		})
	}
	wg.Wait()

	seen := make(map[int]bool)
	for i := range n {
		mustDo(t, errs[i])
		if seen[tasks[i]] {
			t.Fatalf("map task %d handed out twice", tasks[i])
		}
		seen[tasks[i]] = true
	}
}

func newCoordinator(t *testing.T, nMap, nReduce int) *coordinator.Coordinator {
	t.Helper()
	splits := make([]string, nMap)
	for i := range splits {
		splits[i] = fmt.Sprintf("s%d", i)
	}
	c, err := coordinator.New(splits, nReduce, coordinator.Options{TaskTimeout: time.Minute})
	mustDo(t, err)
	return c
}

func newClient(t *testing.T, addr string) *remote.Client {
	client := &remote.Client{Addr: addr}
	t.Cleanup(func() { mustDo(t, client.Close()) })
	return client
}

func mustRequest(t *testing.T, client *remote.Client) coordinator.Assignment {
	t.Helper()
	a, err := client.RequestTask(context.Background(), "w")
	mustDo(t, err)
	return a
}

func mustDo(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// A coordinator restarted on the same address runs a new job: workers of the
// old job must be turned away, not handed its tasks.
func TestAClientOfAnotherJobIsRejected(t *testing.T) {
	s := startServer(t, newCoordinator(t, 2, 1))
	client := newClient(t, s.addr)
	mustRequest(t, client) // the client learns the job
	s.stop(t)
	startServerAt(t, s.addr, newCoordinator(t, 2, 1))

	err := requestPastStaleConnection(client)

	if err == nil || errors.Is(err, worker.ErrUnreachable) {
		t.Fatalf("request from the old job's worker = %v, want a rejection", err)
	}
}

func TestReportsWithoutAJobAreRejected(t *testing.T) {
	c := newCoordinator(t, 1, 1)
	s := startServer(t, c)
	first := newClient(t, s.addr)
	a := mustRequest(t, first)
	fresh := newClient(t, s.addr) // never asked for a task, so it knows no job

	completed := fresh.ReportCompletion(context.Background(), coordinator.Completion{Kind: a.Kind, Task: a.Task, Attempt: a.Attempt, Location: "loc"})
	failed := fresh.ReportFailure(context.Background(), coordinator.Failure{Kind: a.Kind, Task: a.Task, Attempt: a.Attempt, Err: "boom"})

	for _, err := range []error{completed, failed} {
		if err == nil || errors.Is(err, worker.ErrUnreachable) {
			t.Fatalf("report from a client of no job = %v, want a rejection", err)
		}
	}
}

// requestPastStaleConnection asks for a task, once more if the first call only
// found the connection to the old server broken.
func requestPastStaleConnection(client *remote.Client) error {
	_, err := client.RequestTask(context.Background(), "w")
	if errors.Is(err, worker.ErrUnreachable) {
		_, err = client.RequestTask(context.Background(), "w")
	}
	return err
}

func TestTheWorkerIDCrossesTheWire(t *testing.T) {
	logger, logs := logtest.New()
	c, err := coordinator.New([]string{"s0"}, 1, coordinator.Options{TaskTimeout: time.Minute, Logger: logger})
	mustDo(t, err)
	client := newClient(t, startServer(t, c).addr)

	a, err := client.RequestTask(context.Background(), "host-7")
	mustDo(t, err)
	mustDo(t, client.ReportCompletion(context.Background(), coordinator.Completion{Kind: a.Kind, Task: a.Task, Attempt: a.Attempt, Location: "loc", Worker: "host-7"}))

	logtest.AssertAttrs(t, logs.Only(t, "task assigned"), map[string]any{"worker": "host-7"})
	logtest.AssertAttrs(t, logs.Only(t, "task completed"), map[string]any{"worker": "host-7"})
}
