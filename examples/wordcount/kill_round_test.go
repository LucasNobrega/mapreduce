package main

import (
	"errors"
	"math/rand/v2"
	"os"
	"syscall"
	"testing"
	"time"
)

// killRound runs the word count with a few workers, SIGKILLs some of them at
// random moments, starts a replacement for each, and checks the counts.
type killRound struct {
	wordcount string
	random    *rand.Rand
}

func (r killRound) run(t *testing.T) {
	files := newJobFiles(t, 8)
	coordinator := files.startCoordinator(t, r.wordcount, "-task-timeout", "1s")
	workers := files.startWorkers(t, r.wordcount, coordinator.addr, 1+r.random.IntN(3))

	landed := 0
	kills := 1 + r.random.IntN(3)
	for range kills {
		time.Sleep(time.Duration(r.random.Int64N(int64(100 * time.Millisecond))))
		victim := r.random.IntN(len(workers))
		if killAnyway(workers[victim]) {
			landed++
		}
		workers[victim] = files.startWorker(t, r.wordcount, coordinator.addr)
	}

	for _, w := range workers {
		w.mustSucceed(t)
	}
	coordinator.mustSucceed(t)
	files.assertResults(t)
	t.Logf("%d of %d kills landed on a running worker", landed, kills)
}

// killAnyway SIGKILLs p unless it has already exited, waits for it, and
// reports whether the kill landed.
func killAnyway(p *process) bool {
	err := p.cmd.Process.Signal(syscall.SIGKILL)
	_ = p.wait() // a killed worker exits with an error; one that had finished, with nil
	return !errors.Is(err, os.ErrProcessDone)
}
