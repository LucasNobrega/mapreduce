// Command wordcount counts the words in text files with a coordinator and
// workers, which can run on different machines sharing a filesystem.
//
//	wordcount coordinator [-v] [-listen :7070] [-reduces 4] [-task-timeout 10s] -shuffle DIR -out DIR FILE...
//	wordcount worker [-v] -coordinator HOST:7070 -shuffle DIR -out DIR FILE...
//
// Every process is given the same files and directories, as paths that work
// on its machine. The results are in DIR/part-00000 and on, one
// "word<TAB>count" line per word. The coordinator prints the address it
// listens on, and removes the shuffle directory once the job is over. Both
// log to stderr; -v adds a line for every task.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/LucasNobrega/mapreduce/cluster"
	"github.com/LucasNobrega/mapreduce/file"
)

var errUsage = errors.New("expected the subcommand coordinator or worker")

const usage = `usage:
  wordcount coordinator [-v] [-listen :7070] [-reduces 4] [-task-timeout 10s] -shuffle DIR -out DIR FILE...
  wordcount worker [-v] -coordinator HOST:PORT -shuffle DIR -out DIR FILE...`

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	err := run(ctx, os.Args[1:], os.Stdout)
	if errors.Is(err, errUsage) {
		fmt.Fprintln(os.Stderr, usage)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "wordcount:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, stdout io.Writer) error {
	if len(args) == 0 {
		return errUsage
	}
	switch args[0] {
	case "coordinator":
		return runCoordinator(ctx, args[1:], stdout)
	case "worker":
		return runWorker(ctx, args[1:])
	}
	return errUsage
}

func runCoordinator(ctx context.Context, args []string, stdout io.Writer) error {
	flags := flag.NewFlagSet("coordinator", flag.ContinueOnError)
	listen := flags.String("listen", ":7070", "address to listen on for workers")
	reduces := flags.Int("reduces", 4, "number of reduce tasks, and of output files")
	taskTimeout := flags.Duration("task-timeout", 10*time.Second, "hand a task out again if its worker is quiet for this long")
	dirs := addDirFlags(flags)
	verbose := addVerboseFlag(flags)
	if err := flags.Parse(args); err != nil {
		return err
	}
	if err := dirs.check(flags.Args()); err != nil {
		return err
	}

	l, err := net.Listen("tcp", *listen)
	if err != nil {
		return err
	}
	if _, err := fmt.Fprintf(stdout, "listening on %s\n", l.Addr()); err != nil {
		return errors.Join(err, l.Close())
	}
	jobErr := cluster.RunCoordinator(ctx, cluster.CoordinatorConfig{Listener: l, Input: file.NewInput(flags.Args()...), Reduces: *reduces, TaskTimeout: *taskTimeout, Logger: newLogger(*verbose)})
	return errors.Join(jobErr, dirs.cleanUp())
}

func runWorker(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("worker", flag.ContinueOnError)
	coordinator := flags.String("coordinator", "", "the coordinator's address, host:port")
	dirs := addDirFlags(flags)
	verbose := addVerboseFlag(flags)
	if err := flags.Parse(args); err != nil {
		return err
	}
	if err := dirs.check(flags.Args()); err != nil {
		return err
	}

	shuffle, err := file.NewShuffle(dirs.shuffle)
	if err != nil {
		return err
	}
	output, err := file.NewOutput(dirs.out)
	if err != nil {
		return err
	}
	cfg := cluster.WorkerConfig{Coordinator: *coordinator, Input: file.NewInput(flags.Args()...), Shuffle: shuffle, Output: output, Logger: newLogger(*verbose)}
	return cluster.RunWorker(ctx, wordCount, cfg)
}
