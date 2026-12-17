# mapreduce

[![CI](https://github.com/LucasNobrega/mapreduce/actions/workflows/ci.yml/badge.svg)](https://github.com/LucasNobrega/mapreduce/actions/workflows/ci.yml)
[![Go Reference](https://pkg.go.dev/badge/github.com/LucasNobrega/mapreduce.svg)](https://pkg.go.dev/github.com/LucasNobrega/mapreduce)

A MapReduce library for Go. You write a `Map` and a `Reduce`; the library splits the input into
tasks, runs them on workers, moves map output to the reducers, and recovers from workers that crash
or go quiet. The same job runs in one process, or as a coordinator and workers on several machines.

It follows the design in [MapReduce: Simplified Data Processing on Large
Clusters](https://research.google/pubs/mapreduce-simplified-data-processing-on-large-clusters/)
(Dean & Ghemawat, OSDI 2004).

- **Pluggable.** Where the input comes from, how map output reaches the reducers, and where the
  results go are interfaces. In-memory and file implementations are included, and a contract test
  suite checks your own.
- **Fault tolerant.** A task whose worker dies or stops answering is handed to another worker. Each
  attempt writes its output apart and publishes it atomically, so a half-finished or late attempt
  never corrupts the result.
- **Streaming API.** `Map` emits pairs through a callback and `Reduce` reads a key's values as an
  iterator, so neither has to build a slice, and the reduce side never holds more than one record
  per map task. Both get the worker's `context.Context`, so a long call can stop when the worker does.
- **Standard library only.** `net/rpc` over TCP between processes, `log/slog` for logs.

> **Status: v0.1.** The API may change before v1. Map output must go on storage every worker can
> reach, such as a shared filesystem, and a map task sorts its output in memory. See [what's
> next](#whats-next).

## Install

```sh
go get github.com/LucasNobrega/mapreduce
```

Requires Go 1.25 or later. CI builds and tests with 1.25, the oldest supported version.

## Quick start

This job finds, for every web page, the pages that link to it:

```go
package main

import (
	"context"
	"fmt"
	"iter"
	"log"
	"slices"
	"strings"

	"github.com/LucasNobrega/mapreduce"
	"github.com/LucasNobrega/mapreduce/local"
	"github.com/LucasNobrega/mapreduce/memory"
)

// linkSources is the Map: a record is a page and the pages it links to,
// and each link becomes (target, source).
func linkSources(ctx context.Context, page, links string, emit func(key, value string)) error {
	for target := range strings.FieldsSeq(links) {
		emit(target, page)
	}
	return nil
}

// listSources is the Reduce: it lists the pages that link to target, each once.
func listSources(ctx context.Context, target string, sources iter.Seq[string], emit func(value string)) error {
	pages := slices.Compact(slices.Sorted(sources))
	emit(strings.Join(pages, ","))
	return nil
}

func main() {
	job := mapreduce.Job{Map: linkSources, Reduce: listSources}

	// Each slice is one map task.
	input := memory.NewInput(
		[]mapreduce.KeyValue{
			{Key: "home.html", Value: "about.html blog.html"},
			{Key: "about.html", Value: "home.html"},
		},
		[]mapreduce.KeyValue{
			{Key: "blog.html", Value: "home.html about.html"},
			{Key: "post.html", Value: "home.html home.html blog.html"},
		},
	)
	output := memory.NewOutput()

	err := local.Run(context.Background(), job, local.Config{Input: input, Output: output, Reduces: 2})
	if err != nil {
		log.Fatal(err)
	}

	for reduceTask := range 2 {
		results, _ := output.Result(reduceTask)
		for _, kv := range results {
			fmt.Printf("%s <- %s\n", kv.Key, kv.Value)
		}
	}
}
```

```text
blog.html <- home.html,post.html
about.html <- blog.html,home.html
home.html <- about.html,blog.html,post.html
```

`local.Run` runs a coordinator and a pool of worker goroutines in one process, which suits tests,
small jobs, and trying a job out. The key of each emitted pair picks the reduce task, so each reduce
task's results are sorted by key, but the order across reduce tasks follows the hash. This program
is the root package's example, so `go test` checks that it still prints exactly this.

## Running on several machines

A Go function can't be sent over the network, so every worker is a program with the job compiled in.
Your program decides which role it plays and calls one of two functions from `cluster`:

```go
// On one machine: hand out the tasks.
l, err := net.Listen("tcp", ":7070")
// ...
err = cluster.RunCoordinator(ctx, cluster.CoordinatorConfig{
	Listener: l,
	Input:    file.NewInput(paths...),
	Reduces:  4,
})

// On every worker machine: run tasks until the coordinator says the job is over.
shuffle, err := file.NewShuffle("/mnt/shared/shuffle")
// ...
output, err := file.NewOutput("/mnt/shared/out")
// ...
err = cluster.RunWorker(ctx, job, cluster.WorkerConfig{
	Coordinator: "coordinator-host:7070",
	Input:       file.NewInput(paths...),
	Shuffle:     shuffle,
	Output:      output,
})
```

The `file` plug-ins keep map output and results in directories every worker can reach: a local disk
for one machine, NFS or EFS for several. Results land in `out/part-00000`, `out/part-00001` and so
on, as `key<TAB>value` lines. Both functions block until the job is over and return its error. The
[`cluster` example](https://pkg.go.dev/github.com/LucasNobrega/mapreduce/cluster#example-package)
runs a coordinator and two workers end to end.

[`examples/wordcount`](examples/wordcount) is a complete program with `coordinator` and `worker`
subcommands. On one machine:

```sh
go build -o wordcount ./examples/wordcount
./wordcount coordinator -shuffle /tmp/shuffle -out /tmp/out *.txt &
./wordcount worker -coordinator localhost:7070 -shuffle /tmp/shuffle -out /tmp/out *.txt &
./wordcount worker -coordinator localhost:7070 -shuffle /tmp/shuffle -out /tmp/out *.txt
cat /tmp/out/part-*
```

Workers can join at any time. Kill one with `kill -9` and, as long as another is left, the job still
finishes. Add `-v` to log every task.

## How it works

```mermaid
flowchart LR
    In[(Input)] -->|split| M1[map task]
    In -->|split| M2[map task]
    M1 -->|partition 0..R-1| S[(Shuffle)]
    M2 -->|partition 0..R-1| S
    S -->|partition 0| R1[reduce task]
    S -->|partition 1| R2[reduce task]
    R1 --> Out[(Output)]
    R2 --> Out
    C{{Coordinator}} -.assigns.-> M1 & M2 & R1 & R2
```

1. The **Input** divides the data into splits, one map task each.
2. Workers ask the **coordinator** for a task. A map task calls `Map` on every record of its split.
   The key of each emitted pair picks one of R partitions: an FNV-1a hash by default, or your own
   `Job.Partition`.
3. The map task writes its partitions, sorted by key, to the **Shuffle**, and reports where they
   are.
4. Once every map task is done, reduce task *r* reads partition *r* of every map task's output,
   merges them by key, and calls `Reduce` once per key with all of its values.
5. Each reduce task writes its results to the **Output**. The job is over when all of them have.

Workers pull work, so the coordinator never needs to know where they run, and a dead worker simply
stops asking. [docs/architecture.md](docs/architecture.md) describes every component and the rules
each one guarantees.

## Plug-ins

| Interface | Job | Included |
|---|---|---|
| `Input` | Divides the input into splits and reads their records | `memory.Input`; `file.Input` (text files, one record per line) |
| `Shuffle` | Stores map output by partition and serves it to reducers | `memory.Shuffle`; `file.Shuffle` (a shared filesystem) |
| `Output` | Stores the results, one part per reduce task | `memory.Output`; `file.Output` (`key<TAB>value` files) |

Splits and shuffle locations are opaque strings that only their implementation understands, so a
new plug-in (an S3 shuffle, a database input) needs nothing but the root package. Each attempt of a
task writes through a writer of its own and publishes with `Commit`; nothing is visible before
that. An Input must also be repeatable: the same splits every time, and the same records when a
split is read again, since a task that runs again must see the same input. The `plugtest` package
checks that an implementation keeps these rules:

```go
func TestMyShuffle(t *testing.T) {
	plugtest.TestShuffle(t, func(t *testing.T) mapreduce.Shuffle {
		return myshuffle.New(t.TempDir())
	})
}

// TestInput says what each split must hold; the Input decides the keys.
func TestMyInput(t *testing.T) {
	plugtest.TestInput(t, func(t *testing.T, splits [][]string) mapreduce.Input {
		return myinput.Holding(splits)
	})
}
```

## Failure handling

| What happens | What the library does |
|---|---|
| A worker crashes or stops answering | After `TaskTimeout` (10s by default) its task goes to another worker. |
| Map, Reduce or a plug-in returns an error or panics | The attempt is aborted and the task is retried at once. After `MaxAttempts` (4) failures of one task, the job fails. |
| A slow attempt finishes after it was replaced | The first attempt to finish wins; later reports are ignored. |
| A worker dies halfway through writing | Its files were never published, so no reader sees them. |
| A shuffle file is cut short or corrupted | Reading it is an error and the reduce attempt is retried; it is never read as a shorter partition. |
| A call to the coordinator fails on the network | The worker retries with growing waits, for up to 10s. |
| A worker left over from an earlier job reaches a new coordinator | It is turned away: its calls carry the other job's ID. |
| The coordinator crashes | The job is lost and must be run again. |

`Reduce` must be deterministic: when two attempts of a reduce task both finish, the output keeps
only one of them.

A chaos test checks all of this together. Each round draws a job shape, the memory or file
plug-ins and a mix of the faults above from a seed, adds workers killed at the worst moments
(just given a task, halfway through a write, after committing but before reporting), and
requires the output to be byte for byte that of a run with one worker and no faults. Rounds run
on a fake clock, so every push runs 50 and a nightly job a thousand, and a failing round prints
the command that replays it.

## Logging

Pass a `*slog.Logger` in the config to see what happens to tasks; without one, nothing is logged. At
Info a job logs a few lines plus its problems, and at Debug every task as well. Each line says which
job, task, attempt and worker it is about, and a timeout names the worker that went quiet:

```text
time=… level=WARN msg="attempt timed out" job=… kind=map task=3 attempt=1 worker=node-a-4120
```

## Packages

| Package | What it holds |
|---|---|
| [`mapreduce`](https://pkg.go.dev/github.com/LucasNobrega/mapreduce) | `Job`, `KeyValue` and the plug-in interfaces |
| [`local`](https://pkg.go.dev/github.com/LucasNobrega/mapreduce/local) | `Run`: a whole job in one process |
| [`cluster`](https://pkg.go.dev/github.com/LucasNobrega/mapreduce/cluster) | `RunCoordinator` and `RunWorker`: a job across processes, over TCP |
| [`memory`](https://pkg.go.dev/github.com/LucasNobrega/mapreduce/memory) | In-memory Input, Shuffle and Output |
| [`file`](https://pkg.go.dev/github.com/LucasNobrega/mapreduce/file) | File Input, shared-filesystem Shuffle, file Output |
| [`plugtest`](https://pkg.go.dev/github.com/LucasNobrega/mapreduce/plugtest) | Contract tests for your own Input, Shuffle and Output |

## What's next

- A shuffle served over HTTP by the worker that ran the map, so no shared filesystem is needed. Its
  output dies with the worker, so a dead worker's finished map tasks must run again.
- Heartbeats, so the coordinator notices a dead worker without waiting for a task to time out.
- Backup tasks: near the end of a job, run the last tasks twice and keep whichever finishes first.
- A combiner, to shrink map output before the shuffle, and map output that spills to disk.

## Development

```sh
make test         # unit tests with the race detector
make integration  # builds examples/wordcount and runs it as real processes, killing workers
make chaos        # a thousand chaos rounds (make test runs 50)
make fuzz         # fuzz the shuffle file decoder (make test runs the seed inputs)
make check        # everything CI runs: gofmt, go vet, golangci-lint and both test suites
```

## License

[Apache License 2.0](LICENSE)
