package cluster_test

import (
	"context"
	"fmt"
	"iter"
	"log"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/LucasNobrega/mapreduce"
	"github.com/LucasNobrega/mapreduce/cluster"
	"github.com/LucasNobrega/mapreduce/file"
)

// index finds, for every word, the files it appears in.
var index = mapreduce.Job{Map: wordFiles, Reduce: listFiles}

// wordFiles is the Map. The file Input keys each line by "<path>:<byte offset>".
func wordFiles(ctx context.Context, key, line string, emit func(key, value string)) error {
	path := key[:strings.LastIndex(key, ":")]
	for word := range strings.FieldsSeq(line) {
		emit(word, filepath.Base(path))
	}
	return nil
}

// listFiles is the Reduce: it lists the files a word appears in, each once.
func listFiles(ctx context.Context, word string, files iter.Seq[string], emit func(value string)) error {
	emit(strings.Join(slices.Compact(slices.Sorted(files)), ","))
	return nil
}

// A coordinator and two workers, here in one process for the example. In a
// real deployment each runs in its own process, on machines that share the
// shuffle and output directories; examples/wordcount is such a program.
func Example() {
	dir, err := os.MkdirTemp("", "index")
	if err != nil {
		log.Fatal(err)
	}
	defer removeDir(dir)
	input := file.NewInput(
		writeText(dir, "a.txt", "red fox\nblue fox\n"),
		writeText(dir, "b.txt", "red dog\n"),
	)

	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		log.Fatal(err)
	}
	coordinatorCfg := cluster.CoordinatorConfig{Listener: l, Input: input, Reduces: 1, Linger: time.Second}
	coordinator := make(chan error, 1)
	go func() { coordinator <- cluster.RunCoordinator(context.Background(), coordinatorCfg) }()

	var workers sync.WaitGroup
	for range 2 {
		workers.Go(func() {
			if err := cluster.RunWorker(context.Background(), index, configFor(l.Addr().String(), dir, input)); err != nil {
				log.Fatal(err)
			}
		})
	}
	workers.Wait()
	if err := <-coordinator; err != nil {
		log.Fatal(err)
	}

	result, err := os.ReadFile(filepath.Join(dir, "out", "part-00000"))
	if err != nil {
		log.Fatal(err)
	}
	fmt.Print(string(result))
	// Output:
	// blue	a.txt
	// dog	b.txt
	// fox	a.txt
	// red	a.txt,b.txt
}

// configFor gives a worker the coordinator's address and the job's files.
// Every worker must see the same input, shuffle and output directories.
func configFor(addr, dir string, input *file.Input) cluster.WorkerConfig {
	shuffle, err := file.NewShuffle(filepath.Join(dir, "shuffle"))
	if err != nil {
		log.Fatal(err)
	}
	output, err := file.NewOutput(filepath.Join(dir, "out"))
	if err != nil {
		log.Fatal(err)
	}
	return cluster.WorkerConfig{Coordinator: addr, Input: input, Shuffle: shuffle, Output: output}
}

func writeText(dir, name, content string) string {
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		log.Fatal(err)
	}
	return path
}

func removeDir(dir string) {
	if err := os.RemoveAll(dir); err != nil {
		log.Print(err)
	}
}
