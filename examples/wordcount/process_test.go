package main

import (
	"context"
	"fmt"
	"maps"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

// The tests in this file run the word count as real processes: a goroutine
// can't die the way a process does under SIGKILL, with no deferred call, no
// Abort and no last report. They take seconds, so `go test -short` skips them.

func TestProcessesCountWords(t *testing.T) {
	skipIfShort(t)
	wordcount := build(t, ".")
	files := newJobFiles(t, 3)
	coordinator := files.startCoordinator(t, wordcount)

	workers := files.startWorkers(t, wordcount, coordinator.addr, 3)

	for _, w := range workers {
		w.mustSucceed(t)
	}
	coordinator.mustSucceed(t)
	files.assertResults(t)
}

func TestProcessesSurviveAWorkerKilledMidTask(t *testing.T) {
	skipIfShort(t)
	wordcount, hangworker := build(t, "."), build(t, "./testdata/hangworker")
	files := newJobFiles(t, 3)
	coordinator := files.startCoordinator(t, wordcount, "-task-timeout", "1s")
	victim := files.startWorker(t, hangworker, coordinator.addr)
	victim.waitForLine(t, "in map") // it holds a map task now

	victim.kill(t)
	workers := files.startWorkers(t, wordcount, coordinator.addr, 2)

	for _, w := range workers {
		w.mustSucceed(t)
	}
	coordinator.mustSucceed(t)
	files.assertResults(t)
}

// A few rounds of workers SIGKILLed at random moments and replaced. Kill times
// are real, so the seed in the log doesn't replay a round; internal/chaos has
// the replayable rounds, on fake time.
func TestProcessesSurviveRandomKills(t *testing.T) {
	skipIfShort(t)
	seed := uint64(time.Now().UnixNano())
	t.Logf("seed %d", seed)
	r := killRound{wordcount: build(t, "."), random: rand.New(rand.NewPCG(seed, 0))}
	for i := range 3 {
		t.Run(fmt.Sprintf("round-%d", i), r.run)
	}
}

// jobFiles is one job's files: its input, its directories, and the counts it must produce.
type jobFiles struct {
	dir    string
	inputs []string
	want   map[string]int
}

// newJobFiles writes n input files of words, with punctuation and mixed case, the
// same every time, and counts them with the example's own Map.
func newJobFiles(t *testing.T, n int) *jobFiles {
	t.Helper()
	r := &jobFiles{dir: t.TempDir(), want: make(map[string]int)}
	vocabulary := strings.Fields("The the THE fox, dog. cat! Café café über naïve don't a-b quick lazy")
	random := rand.New(rand.NewPCG(3, 4))
	for f := range n {
		var text strings.Builder
		for range 300 {
			for range 1 + random.IntN(10) {
				text.WriteString(vocabulary[random.IntN(len(vocabulary))] + " ")
			}
			text.WriteString("\n")
		}
		path := filepath.Join(r.dir, fmt.Sprintf("in-%d.txt", f))
		mustDo(t, os.WriteFile(path, []byte(text.String()), 0o644))
		r.inputs = append(r.inputs, path)
		for line := range strings.Lines(text.String()) {
			mustDo(t, countWords(context.Background(), "", line, r.count))
		}
	}
	return r
}

func (r *jobFiles) count(word, one string) {
	n, _ := strconv.Atoi(one)
	r.want[word] += n
}

// dirArgs are the flags and files every process of the run gets.
func (r *jobFiles) dirArgs() []string {
	return append([]string{"-shuffle", r.dir + "/shuffle", "-out", r.dir + "/out"}, r.inputs...)
}

func (r *jobFiles) startCoordinator(t *testing.T, bin string, flags ...string) *coordinatorProcess {
	t.Helper()
	args := append([]string{"coordinator", "-listen", "127.0.0.1:0", "-reduces", "4"}, flags...)
	p := start(t, bin, append(args, r.dirArgs()...)...)
	addr := strings.TrimPrefix(p.waitForLine(t, "listening on "), "listening on ")
	return &coordinatorProcess{process: p, addr: addr}
}

// startWorker starts one worker. bin is the example, or a helper that takes
// the same flags as its worker subcommand.
func (r *jobFiles) startWorker(t *testing.T, bin, addr string) *process {
	t.Helper()
	args := []string{"-coordinator", addr}
	if filepath.Base(bin) == "wordcount" {
		args = append([]string{"worker"}, args...)
	}
	return start(t, bin, append(args, r.dirArgs()...)...)
}

func (r *jobFiles) startWorkers(t *testing.T, bin, addr string, n int) []*process {
	t.Helper()
	workers := make([]*process, n)
	for i := range workers {
		workers[i] = r.startWorker(t, bin, addr)
	}
	return workers
}

// assertResults checks the counts in the output files, and that the
// coordinator removed the shuffle directory.
func (r *jobFiles) assertResults(t *testing.T) {
	t.Helper()
	got := make(map[string]int)
	parts, err := filepath.Glob(r.dir + "/out/part-*")
	mustDo(t, err)
	for _, part := range parts {
		content, err := os.ReadFile(part)
		mustDo(t, err)
		for line := range strings.Lines(string(content)) {
			word, n, _ := strings.Cut(strings.TrimSuffix(line, "\n"), "\t")
			got[word], err = strconv.Atoi(n)
			mustDo(t, err)
		}
	}
	if !maps.Equal(got, r.want) {
		t.Fatalf("counts:\n got  %v\n want %v", got, r.want)
	}
	if _, err := os.Stat(r.dir + "/shuffle"); !os.IsNotExist(err) {
		t.Fatalf("the shuffle directory is still there (stat: %v)", err)
	}
}

type coordinatorProcess struct {
	*process
	addr string
}

func skipIfShort(t *testing.T) {
	if testing.Short() {
		t.Skip("starts processes; skipped with -short")
	}
}

// processTimeout bounds every wait on a process, so a hang fails the test
// instead of stalling it until go test's own timeout.
const processTimeout = 30 * time.Second

func (p *process) kill(t *testing.T) {
	t.Helper()
	mustDo(t, p.cmd.Process.Signal(syscall.SIGKILL))
	if err := p.wait(); err == nil {
		t.Fatal("the killed worker exited with status 0")
	}
}
