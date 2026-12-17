// Command hangworker is a worker for the multi-process test. Its Map prints
// "in map" and then hangs, so the test knows this worker holds a task when it
// kills it.
//
//	hangworker -coordinator HOST:PORT -shuffle DIR -out DIR FILE...
package main

import (
	"context"
	"flag"
	"fmt"
	"iter"
	"os"
	"time"

	"github.com/LucasNobrega/mapreduce"
	"github.com/LucasNobrega/mapreduce/cluster"
	"github.com/LucasNobrega/mapreduce/file"
)

func main() {
	coordinator := flag.String("coordinator", "", "the coordinator's address")
	shuffleDir := flag.String("shuffle", "", "shuffle directory")
	outDir := flag.String("out", "", "output directory")
	flag.Parse()

	shuffle, err := file.NewShuffle(*shuffleDir)
	exitOn(err)
	output, err := file.NewOutput(*outDir)
	exitOn(err)
	cfg := cluster.WorkerConfig{Coordinator: *coordinator, Input: file.NewInput(flag.Args()...), Shuffle: shuffle, Output: output}
	exitOn(cluster.RunWorker(context.Background(), mapreduce.Job{Map: hang, Reduce: neverCalled}, cfg))
}

func hang(ctx context.Context, key, value string, emit func(key, value string)) error {
	fmt.Println("in map")
	time.Sleep(time.Hour)
	return nil
}

func neverCalled(ctx context.Context, key string, values iter.Seq[string], emit func(value string)) error {
	panic("hangworker: Reduce called")
}

func exitOn(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "hangworker:", err)
		os.Exit(1)
	}
}
