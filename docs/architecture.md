# Architecture

This document describes the library as it is today. Parts that are planned but not built yet are
marked as such.

## Overview

A job is a user-supplied `Map` and `Reduce`. The library splits the input into map tasks, runs them
on workers, moves map output to reduce tasks through a **shuffle**, and writes the reduce results to
an **output**. A **coordinator** decides which worker runs which task, and recovers from workers that
go quiet.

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

Workers **pull** work: they ask the coordinator for a task, run it, and report it done. The coordinator
never has to know where workers live, and a dead worker simply stops asking.

## Package layout

```
mapreduce/            the contract: KeyValue, Job, Input, Shuffle, Output
├── memory/           in-memory Input, Shuffle and Output
├── file/             text-file Input, shared-filesystem Shuffle, key<TAB>value file Output
├── plugtest/         contract tests that any Input/Shuffle/Output implementation can run
├── local/            runs a whole job in one process
├── cluster/          runs a coordinator and workers as separate processes, over TCP
├── examples/
│   └── wordcount/    command-line word count on files, with both subcommands
└── internal/
    ├── coordinator/  hands out tasks, tracks attempts, decides when the job is over
    ├── worker/       runs map and reduce tasks for a coordinator
    ├── remote/       the coordinator and its workers over the network (net/rpc over TCP)
    ├── merge/        k-way merge of sorted streams
    ├── logtest/      captures log records, for tests that check what was logged
    ├── fault/        injects faults into a worker's calls, for chaos tests
    └── chaos/        the chaos test (test files only)
```

The root package holds only types and interfaces, and imports nothing from the module. Everything
else imports it, so there are no import cycles, and an implementation of a plug-in point (an S3
shuffle, say) only needs the root package. This is how Apache Beam's Go SDK is laid out: the `beam`
package defines pipelines, and runners live in packages of their own. The coordinator, the worker and
the merge are under `internal/`, so they can change freely; users reach them through the entry points
`local.Run`, `cluster.RunCoordinator` and `cluster.RunWorker`.

## Components

### Job (`job.go`)

```go
type Job struct {
    Map       MapFunc       // func(ctx, key, value string, emit func(key, value string)) error
    Reduce    ReduceFunc    // func(ctx, key string, values iter.Seq[string], emit func(value string)) error
    Partition PartitionFunc // optional; default: hash of the key modulo the number of reduce tasks
}
```

- Keys and values are `string`. A Go string can hold arbitrary bytes, so binary records still fit.
- Map and Reduce **stream**: Map emits as many pairs as it likes, and Reduce receives its values as an
  iterator. Neither the output of one Map call nor the values of one key have to fit in memory.
- **They get the worker's context.** `ctx` is done when the worker is told to stop (the context given
  to `local.Run` or `cluster.RunWorker`), so a Map that waits on a network call can return
  `ctx.Err()`. The worker also checks it between records and keys, and a task cut short this way is
  not reported as failed: shutting down isn't the task's fault, so it doesn't count toward
  `MaxAttempts`, and the coordinator hands the task out again once it times out. Neither a replaced
  attempt nor the end of the job cancels it; the coordinator has no way to reach a worker between
  its calls.
- **`emit` returns nothing**, as in the paper. A write that fails, or a key the partition function
  sends out of range, is kept and fails the task once the current call returns.

### Plug-in points (`plug.go`)

| Interface | Role | Implementations |
|---|---|---|
| `Input` | Lists splits (one per map task) and reads the records of a split | `memory.Input`; `file.Input` (text lines) |
| `Shuffle` | Stores map output by partition and serves it to reducers | `memory.Shuffle`; `file.Shuffle` (shared filesystem); local disk + HTTP, RAM + HTTP *(planned)* |
| `Output` | Stores the results of each reduce task | `memory.Output`; `file.Output` (`key<TAB>value` lines) |

Rules every implementation follows. `plugtest.TestInput`, `plugtest.TestShuffle` and
`plugtest.TestOutput` check them, and an implementation calls them from its own tests, the way
`testing/fstest.TestFS` checks any `fs.FS`:

- **Input is repeatable.** `Splits` lists the same splits in the same order every time, and reading a
  split again yields the same records, keys included: a task that runs again must see the same input.
  `TestInput` hands an implementation the values each split must hold and checks those values, not
  the keys, since each Input decides what its keys are.

- **Splits and locations are opaque strings.** Only the implementation that produced one knows what it
  means (an index, a path, a `host:port`), and strings travel over the network unchanged.
- **Writes are attempt-scoped and immutable.** Each attempt of a task writes through its own writer.
  Nothing is visible until `Commit`, which publishes atomically, and committed data is never modified.
  For a shuffle, two attempts of the same map task always get different locations.
- **One location per map task.** It covers all partitions, and reducers read
  `Shuffle.Read(location, partition)`. The coordinator stores M locations, not M×R.
- **`Durable()`** says whether committed map output survives the death of the worker that wrote it.
  The in-memory shuffle is durable, because the data belongs to the process.

### Files (`file`)

Built for a directory every worker can reach: local disk when everything runs on one machine, NFS or
EFS across machines.

- **Input.** One split per file, named by its path. A record is one line: the key is
  `"<path>:<byte offset>"` and the value is the line without `\n` or `\r\n`, the same records as
  Hadoop's `TextInputFormat`. Lines can be any length. `Read` only opens the files the Input was given,
  because a split can arrive over the network. Paths must mean the same file on every worker, and the
  files must not change during the job, or a re-run task could read different records.
- **Shuffle.** Each map attempt writes into a temporary directory, one file per partition, and
  `Commit` renames it to `map-<task>-<attempt>` in one step, so reducers see every partition or none.
  That name is the location: a name, not a full path, so machines can mount the share at different
  places, and `Read` checks its shape so it can't lead outside the directory. Records are stored as
  length-prefixed bytes (like Hadoop's IFile), so any key or value comes back exactly, and a file cut
  short is a read error rather than a shorter partition. A length is only believed as far as the bytes
  go: past 64 KiB the buffer grows as bytes arrive, so a corrupt length costs no more memory than the
  file holds. The decoder is fuzzed. Committed files are readable by every user,
  since workers may run as different users. `Durable()` is true: the files outlive the worker that
  wrote them.
- **Output.** Reduce task *r* writes `part-<r, 5 digits>` with one `key<TAB>value` line per record,
  like Hadoop's `TextOutputFormat`, so results work with `sort`, `grep` and `awk`. A record that
  wouldn't read back the same (a tab or newline in the key, a newline in the value) fails the task
  instead. `Commit` renames a temporary file over the final name, so a second attempt leaves one copy.
- **Cleanup.** `Abort` removes its own temporary files. The output of attempts that lost, and the
  temporary files of workers that crashed mid-task, stay until the job is over. Then whoever created
  the directories removes the shuffle directory, and calls `Output.RemoveTemp` for the output's
  leftover `.tmp-…` files; the word count example does both.
- **No fsync.** On NFS, closing a file sends it to the server. On one machine's local disk, a crash of
  the machine also ends the coordinator, so the job is lost anyway.

### Coordinator (`internal/coordinator`)

Keeps one record per map task and per reduce task, protected by a single mutex.

```mermaid
stateDiagram-v2
    [*] --> idle
    idle --> running: handed out (attempt n)
    running --> running: timed out, handed out again (attempt n+1)
    running --> idle: running attempt reported failed
    running --> completed: first completion of any attempt
    completed --> [*]
```

- **Phases.** Every map task completes before any reduce task is handed out, because a reducer needs
  the output of every map task. A reduce assignment carries the list of map output locations.
- **Waiting and exiting.** When every unfinished task of the current phase is running, a worker is told
  to wait and ask again. When everything is complete, it is told to exit.
- **Timeouts.** A running attempt older than the task timeout is handed out again under a new attempt
  number. This is checked when a worker asks for work, on the monotonic clock.
- **First completion wins.** The first reported completion of a task marks it completed and fixes its
  output location. Later reports for that task, typically from a slow attempt that was timed out, are
  ignored. Reducers therefore never see a location change under them.
- **Validation.** A report that no assignment could have produced (unknown kind, task out of range,
  an attempt never handed out, a map completion without a location) is rejected with an error.
- **Failures.** A worker reports an attempt that failed (Map, Reduce, the input, the shuffle or the
  output returned an error). A failure counts only if it comes from the attempt that is running: the
  task goes back to idle and is handed out at once, without waiting for the timeout. Any other failure
  report is ignored, so a report sent twice over the network counts once, and so does a failure from
  an attempt that had already timed out and been replaced. Once a task has failed `MaxAttempts` times
  (default 4), the whole job fails: an error that comes back every time is a bug in the job or its
  data, and retrying it forever would only hide it. Timeouts don't count as failures, because a slow
  worker says nothing about the task.
- **Done.** `Done()` returns a channel that is closed when the job ends, so callers can `select` on it
  together with cancellation. `Err()` then says how it ended: nil after success, or the error of the
  task that failed too often. Once the job has ended, workers are told to exit and every late report
  is ignored.

- **Job ID.** Each coordinator has a random job ID (`JobID()`), which the network transport uses to
  turn away calls meant for another job.

Defaults: a task timeout of 10s and 4 attempts, both adjustable through the coordinator's options.

### Worker (`internal/worker`, `internal/merge`)

A worker asks the coordinator for a task, runs it, reports how it went, and asks again, until it is
told to exit. It talks to the coordinator through a small interface, `CoordinatorClient` (request a
task, report a completion, report a failure), so the same loop works with a coordinator in the same
process (`LocalClient`) or in another one (`remote.Client`, below).

```mermaid
flowchart LR
    subgraph map task
        R[Input.Read split] --> MF[Map] --> P[partition by key] --> SO[sort each partition by key] --> W[Shuffle writer: Commit]
    end
    subgraph reduce task
        RD[Shuffle.Read partition r<br/>from every map location] --> K[k-way merge by key] --> RF[Reduce, once per key] --> O[Output writer: Commit]
    end
    W -. location .-> RD
```

- **Map tasks sort, reduce tasks merge.** A map task sorts each of its partitions by key before
  committing them, so every partition a reducer reads is already sorted. The reducer then merges them
  with a heap, holding one record per map task: its memory grows with the number of map tasks, not
  with the size of its partition. This is the same split of work as Hadoop's sort-and-spill on the map
  side and merge on the reduce side.
- **Deterministic order.** The sort is stable, so a key's values keep the order Map emitted them in.
  The merge breaks ties by map task number. Running a task again therefore gives the same output.
- **Reduce streams.** Reduce receives a key's values as an iterator straight from the merge. If it
  stops early, the rest of that key's values are skipped.
- **Partitioning.** `Job.Partition` picks the reduce task for a key; the default is an FNV-1a hash
  modulo the number of reduce tasks. A partition number out of range fails the attempt.
- **Nothing half-written is visible.** Output goes through attempt-scoped writers and is published by
  `Commit`. Any error before that aborts the writer, and the attempt is reported as failed with the
  error's text.
- **Waiting.** When there is nothing free, the worker waits 100ms plus up to 50% random jitter, so idle
  workers don't all ask again at the same moment. The jitter of waits and retries comes from the
  global random source unless the worker is given a seeded `Rand`, which the chaos test does so a seed
  replays a run.
- **Panics are failures.** A panic in Map, Reduce, Partition or a plug-in is recovered and reported as
  a failed attempt, with the panic value and the stack. One bad record can't take the process down,
  and a task that panics every time fails the job after `MaxAttempts`, like any other error.
- **Unreachable coordinator.** A call that fails on the network is tried again, waiting 50ms, then
  twice as long each time up to 1s, plus jitter. After 10s of failures on the same call (`RetryFor`),
  the worker gives up. Workers share a network, so a blip reaches all of them at once; giving up at
  the first error would leave nobody to run the job. Sending a call twice is safe: the coordinator
  ignores repeated reports, and a task whose assignment was lost on the way is handed out again when
  it times out. A call the coordinator *rejects* is not retried.
- **Stopping.** The loop returns nil when told to exit, the context's error when it is cancelled, and
  the client's error when the coordinator rejects a call or stays unreachable.

A reduce task keeps one stream, and with the file shuffle one open file, per map task while it
merges, so the number of map tasks is bounded by the open-file limit. A merge in several passes is
*(planned)*. A map task keeps its whole output in memory while it sorts it. Spilling sorted runs to disk, for
splits larger than memory, is *(planned)*.

### Local mode (`local`)

```go
err := local.Run(ctx, job, local.Config{
    Input:   input,   // required
    Output:  output,  // required; read the results from here
    Reduces: 4,       // required
    // Shuffle (default: in memory), Workers (default: one per CPU), TaskTimeout, MaxAttempts
})
```

`Run` starts a coordinator and a pool of worker goroutines in the calling process, and returns when
the job is over: nil on success, the error of the task that failed too often, or the context's error.

- **Nothing outlives `Run`.** It waits for every goroutine it started before returning, so the Output
  is final and no user code is still running when it returns. Cancelling the context reaches Map and
  Reduce through theirs, and the workers stop between records; only a Map that ignores its context
  and never returns makes `Run` wait forever.
- **Results go to the Output.** `Run` returns only an error; the results are wherever the Output put
  them. The same holds for any Output, and memory use doesn't grow with the size of the result.
- **Bad config is an error.** A missing Input, Output, Map or Reduce, or fewer than one reduce task,
  is reported before anything starts.
- **Workers that die.** If a worker goroutine stops mid-task, its task times out and another worker
  runs it. If every worker stops before the job is over, `Run` returns an error instead of waiting.

### Network transport (`internal/remote`)

`remote.Serve(ctx, listener, coordinator)` answers workers' calls with `net/rpc` over TCP, and
`remote.Client` is the worker's side of it, another `CoordinatorClient`.

- **Only three methods on the wire.** The server registers a small handler type with the three calls
  (request a task, report a completion, report a failure), not the coordinator itself.
- **Every call has a deadline.** `net/rpc` takes no context, so the client waits for the reply, the
  caller's context, or a per-call timeout (5s), whichever comes first. A coordinator machine that
  vanishes without closing its connections can't hang a worker. After a timeout or a broken
  connection, the client drops the connection and dials again on the next call.
- **Network error or rejection.** A call that fails on the network comes back wrapping
  `worker.ErrUnreachable`, which the worker retries. An error returned by the coordinator comes back
  as it is, and isn't retried.
- **Who is asking.** A request for a task carries the worker's ID, and reports carry it too, for the
  coordinator's log.
- **One job per coordinator.** Every call carries the coordinator's job ID. A new worker's first
  request has none, and its reply tells it the ID; every later call must carry it, or the coordinator
  rejects it. A coordinator restarted on the same address is a new job, so workers left over from the
  old one are turned away instead of being handed tasks for a job whose Map and Reduce they don't run.
- **Fresh replies.** gob leaves zero fields out of a message, so decoding into a reused struct would
  keep values from the previous reply (task 7, then task 0, would still say 7). Every call decodes into
  a new value.
- **Stopping.** When its context ends, `Serve` closes the listener and every open connection, waits
  for their goroutines, and returns; the port is free again.

### Separate processes (`cluster`)

`cluster.RunCoordinator(ctx, CoordinatorConfig)` serves a job on a listener the caller opened, and
`cluster.RunWorker(ctx, job, WorkerConfig)` runs a worker against it from any process that can reach
the coordinator and the job's data (the `file` plug-ins on a shared filesystem, say).

```mermaid
sequenceDiagram
    participant W as RunWorker
    participant C as RunCoordinator
    W->>C: RequestTask (no job ID)
    C-->>W: map task 0, job ID J
    W->>C: ReportCompletion (J)
    Note over C: ...every reduce task completes: the job is over
    W->>C: RequestTask (J)
    C-->>W: exit
    Note over C: keeps answering "exit" for Linger (3s), then returns
```

- **Lingering.** When the job ends, the coordinator keeps answering for a grace period (`Linger`,
  default 3s) and tells every worker that asks to exit. Idle workers ask every ~150ms, so they all
  hear it and return nil, instead of finding the port closed and giving up with an error.
- **The caller listens.** The coordinator takes a `net.Listener`, so the caller knows the address
  (port 0 included) before the job starts; the example prints `listening on <addr>`.
- **What it returns.** `RunCoordinator` returns nil after success, the error of the task that failed
  too often, or the context's error if it ended before the job did. `RunWorker` returns nil once told
  to exit.
- **Configs are checked up front.** A missing listener, input, plug-in or coordinator address is an
  error at once, not a worker retrying an empty address.

`examples/wordcount` runs both sides from the command line: words are runs of letters, lowercased,
and every process gets the same files and directories. Its coordinator takes `-listen`, `-reduces`
and `-task-timeout`; both subcommands log to stderr, and `-v` adds a line for every task.

### Logging

`local.Config`, `cluster.CoordinatorConfig` and `cluster.WorkerConfig` each take an optional
`*slog.Logger`; without one, nothing is logged. A distributed job is debugged from these lines, so
each says which job, task, attempt and worker it is about.

| Level | Coordinator | Worker |
|---|---|---|
| Info | job started, map phase done, job finished | job over, exiting |
| Warn | attempt failed, attempt timed out | task failed, coordinator unreachable (retrying) |
| Error | job failed | |
| Debug | task assigned, task completed | task started, task done |

- **Workers have names.** A worker sends its ID with every call: `WorkerConfig.ID`, by default
  `<hostname>-<pid>`, which says which machine and process to look at (`local-0`, `local-1`, … in
  local mode). The coordinator remembers which worker runs each attempt, so a timeout names the
  worker that went quiet, not the one taking over.
- **Attributes.** Task lines carry `kind`, `task`, `attempt` and `worker`; every coordinator line
  carries `job`, and every worker line its `worker`.
- **Never under the lock.** The coordinator notes its records while it holds its lock and writes them
  after releasing it, so a slow or blocked log destination can't hold up task assignment. Lines from
  concurrent calls can come out slightly out of order.
- **Quiet by default.** Per-task lines are at Debug, so at Info a job of ten thousand tasks logs a
  handful of lines plus its problems.

## Failure handling today

| Failure | What happens |
|---|---|
| Worker crashes mid-task | Its attempt times out and the task is handed out again. Tested with a worker process killed by `SIGKILL` inside Map. |
| Worker is slow, not dead | Its task is handed out again after the timeout. Whichever attempt completes first wins; the other's output is ignored. |
| Map, Reduce, input, shuffle or output returns an error, or panics | The attempt is aborted and reported as failed, and the task is handed out again at once. |
| A task fails `MaxAttempts` times | The job fails: `Done()` closes and `Err()` returns the last error. Workers are told to exit. |
| Duplicate or late completion report | Ignored. |
| Duplicate failure report, or one from an attempt that was replaced | Ignored: only the running attempt's failure counts. |
| A worker dies while writing to the file shuffle or output | Its temporary files are never published or read. In the shuffle directory they go when it is removed; in the output directory they stay, named `.tmp-…`. |
| A shuffle file is cut short or corrupted | Reading it is an error, so the reduce attempt fails and is retried; it is never read as a shorter partition. A corrupt length can't make the reader allocate more than the file's size. |
| Any report after the job has ended | Ignored. |
| A call to the coordinator fails on the network | The worker tries again with growing waits; after 10s on the same call it returns the error. |
| The coordinator stops answering on an open connection | The call times out after 5s and counts as a network failure. |
| The coordinator rejects a call | The worker returns the error at once. |
| A worker of another job calls (the coordinator was restarted on the same address) | Rejected: the job ID doesn't match, and the worker returns the error. |
| A worker is idle when the job ends | The coordinator tells it to exit during its grace period; it returns nil. |
| Every worker stops before the job is over (local mode) | `Run` returns an error. |
| The caller cancels the context | Map and Reduce see it through their context, and workers stop before the next record or key. The task is not reported; it's handed out again once it times out. In local mode `Run` waits for the workers, then returns the context's error. |
| Coordinator crashes | The job is lost. *(Durable coordinator state is planned.)* |

Tests control time with `testing/synctest`, so timeout behaviour is tested without real waiting.

## Quality checks

Every push runs the same checks on GitHub Actions that `make check` runs locally: `gofmt`, `go vet`,
golangci-lint (its standard linters: errcheck, govet, ineffassign, staticcheck, unused) and the unit
tests with the race detector. The interfaces' contract tests and the coordinator's fake-time tests run
there too, so a broken guarantee shows up as a red build. The worker is tested against a scripted
fake coordinator, so each test drives one path of the loop, and end to end against the real one, both
in the same process and over RPC on a local port.

Integration tests (`make integration`, a CI step of its own) build the word count example and run it
as real processes: a coordinator and three workers on generated files, and again with a worker killed
by `SIGKILL` while it is inside Map. A goroutine can't die that way, with no deferred call, no abort
and no last report. To be sure the kill lands mid-task, the victim is a small helper worker whose Map
prints a line and then hangs; the test kills it once it sees the line, and two real workers finish the
job after the task times out. `make test` passes `-short`, which skips these.

### Fault injection (`internal/fault`)

Chaos tests need failures on demand, many rounds a second, so their workers are goroutines. A
goroutine can't be killed the way a process can, but everything a worker does that anyone else can
see passes through its coordinator client, its shuffle and its output. An `Injector` wraps those three
for one worker and injects faults into the calls through them:

| Fault | What it does |
|---|---|
| Dropped request | The call fails with `ErrUnreachable` before the coordinator sees it; the worker retries it |
| Dropped reply | The coordinator handles the call, then the worker gets `ErrUnreachable` and sends it again |
| Delay | The call waits a random time first, so it can arrive after its task was handed to someone else |
| Write or read error | A write to the shuffle or output fails, or a shuffle read ends in an error partway |
| Kill | At one of three points (just given a task, at a write, after committing instead of reporting), the worker dies |

A kill makes all three wrappers go silent at once: every call after it fails without reaching the
real coordinator or plug-in, and even `Abort` does nothing, so a half-written attempt stays behind as
it would after a crash. To the coordinator and the other workers that is exactly a `SIGKILL`.

Each fault happens with a chance from 0 to 1 (`fault.Rates`), drawn from a random stream of the
worker's own, seeded per run. A shared generator would hand the same draws to different calls from
run to run, depending on how goroutines are scheduled; with one stream per worker, a worker's sequence
of faults is the same for the same seed. With zero rates the wrapped shuffle and output still pass
their contract tests.

### Chaos test (`internal/chaos`)

Each round draws a job from its seed: 1–8 input splits (some empty), 1–5 reduce tasks, 1–6 workers,
the memory or the file plug-ins, and a fault mix in which each kind of fault is either off or on at a
random rate. Delays go up to three times the task timeout, so reports arrive after their task was
handed to someone else. The round runs the job twice, once with one worker and no faults and once
with the faults, and the two outputs must be equal byte for byte, reduce task by reduce task.

- **The job keeps value order.** It lists, for every word, the records the word appears in, in the
  order Reduce gets them. A non-deterministic sort or merge changes the bytes, not only a count.
- **Dead workers are replaced.** A supervisor runs each worker slot, and starts a new worker whenever
  one is killed or gives up on a coordinator it can't reach, so a round can't run out of workers.
- **More than the output.** Every reduce task must have committed; with the file plug-ins, once the
  shuffle directory and the output's temporary files are removed, only the part files may be left.
  A round still running after an hour of fake time fails as a livelock.
- **Fake time.** Rounds run in a `testing/synctest` bubble, so timeouts cost nothing (a thousand rounds
  take about ten seconds) and a deadlock panics at once with every goroutine's stack.
- **Replays.** A failing round prints its seed and the command that replays it. That only works if a
  seed fixes everything that happens: every worker draws its faults and its jitter from streams of
  its own, and the slots start a millisecond apart, so that inside the bubble goroutines run one at a
  time in an order the seed decides. A test runs rounds twice and checks they went the same way.

Every push runs 50 rounds as part of `make test`; a nightly workflow runs a thousand (`make chaos`).
The same workflow fuzzes the shuffle file decoder for five minutes per target (`make fuzz`): any bytes
must decode to records and then at most one error, and any records must survive a round trip. Every
`make test` runs the fuzz seed inputs, among them a file cut at every byte and a length of 2^62.
The integration tests add rounds with real processes: workers `SIGKILL`ed at random moments and
replaced, which real timing makes impossible to replay.

## Not built yet

- Network shuffle (map output served by the mapper), heartbeats, backup tasks for stragglers
