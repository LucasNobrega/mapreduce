package cluster_test

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"maps"
	"math/rand/v2"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/LucasNobrega/mapreduce"
	"github.com/LucasNobrega/mapreduce/cluster"
	"github.com/LucasNobrega/mapreduce/file"
)

var wordCount = mapreduce.Job{Map: countWords, Reduce: countValues}

func countWords(ctx context.Context, key, value string, emit func(key, value string)) error {
	for word := range strings.FieldsSeq(value) {
		emit(word, "1")
	}
	return nil
}

func countValues(ctx context.Context, key string, values iter.Seq[string], emit func(value string)) error {
	n := 0
	for range values {
		n++
	}
	emit(strconv.Itoa(n))
	return nil
}

func failingMap(ctx context.Context, key, value string, emit func(key, value string)) error {
	return errors.New("bad record")
}

// writeCorpus writes n files of words drawn from a small vocabulary, the same
// every run, and returns their paths and how often each word appears.
func writeCorpus(t *testing.T, dir string, n int) ([]string, map[string]int) {
	t.Helper()
	vocabulary := strings.Fields("the a of and to in fox dog cat bird runs jumps sleeps over under quick lazy brown red blue")
	random := rand.New(rand.NewPCG(1, 2))
	counts := make(map[string]int)
	var paths []string
	for f := range n {
		var text strings.Builder
		for range 200 {
			for range 1 + random.IntN(12) {
				word := vocabulary[random.IntN(len(vocabulary))]
				counts[word]++
				text.WriteString(word + " ")
			}
			text.WriteString("\n")
		}
		path := filepath.Join(dir, fmt.Sprintf("in-%d.txt", f))
		mustDo(t, os.WriteFile(path, []byte(text.String()), 0o644))
		paths = append(paths, path)
	}
	return paths, counts
}

// workerConfig points a worker at the coordinator, with the file plug-ins in dir.
func workerConfig(t *testing.T, addr, dir string, paths []string) cluster.WorkerConfig {
	t.Helper()
	shuffle, err := file.NewShuffle(dir + "/shuffle")
	mustDo(t, err)
	output, err := file.NewOutput(dir + "/out")
	mustDo(t, err)
	return cluster.WorkerConfig{Coordinator: addr, Input: file.NewInput(paths...), Shuffle: shuffle, Output: output}
}

// coordinatorRun is a RunCoordinator running in the background.
type coordinatorRun struct {
	addr   string
	cancel context.CancelFunc
	done   chan error
}

// startCoordinator runs RunCoordinator on a free local port, with cfg's Listener set.
func startCoordinator(t *testing.T, cfg cluster.CoordinatorConfig) *coordinatorRun {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	mustDo(t, err)
	cfg.Listener = l
	ctx, cancel := context.WithCancel(context.Background())
	run := &coordinatorRun{addr: l.Addr().String(), cancel: cancel, done: make(chan error, 1)}
	go run.serve(ctx, cfg)
	t.Cleanup(cancel)
	return run
}

func (r *coordinatorRun) serve(ctx context.Context, cfg cluster.CoordinatorConfig) {
	r.done <- cluster.RunCoordinator(ctx, cfg)
}

func (r *coordinatorRun) wait() error {
	return <-r.done
}

// runWorkers runs n workers until they all return, and returns what each returned.
func runWorkers(n int, job mapreduce.Job, cfg cluster.WorkerConfig) []error {
	var wg sync.WaitGroup
	errs := make([]error, n)
	for i := range errs {
		wg.Go(func() { errs[i] = cluster.RunWorker(context.Background(), job, cfg) })
	}
	wg.Wait()
	return errs
}

// readCounts reads every part file in dir as word<TAB>count lines.
func readCounts(t *testing.T, dir string) map[string]int {
	t.Helper()
	parts, err := filepath.Glob(filepath.Join(dir, "part-*"))
	mustDo(t, err)
	counts := make(map[string]int)
	for _, part := range parts {
		content, err := os.ReadFile(part)
		mustDo(t, err)
		for line := range strings.Lines(string(content)) {
			word, n, _ := strings.Cut(strings.TrimSuffix(line, "\n"), "\t")
			counts[word], err = strconv.Atoi(n)
			mustDo(t, err)
		}
	}
	return counts
}

func assertCounts(t *testing.T, got, want map[string]int) {
	t.Helper()
	if !maps.Equal(got, want) {
		t.Fatalf("counts:\n got  %v\n want %v", got, want)
	}
}

func mustDo(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
