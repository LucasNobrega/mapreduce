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

## Components

### Job (`job.go`)

```go
type Job struct {
    Map       MapFunc       // func(key, value string, emit func(key, value string)) error
    Reduce    ReduceFunc    // func(key string, values iter.Seq[string], emit func(value string)) error
    Partition PartitionFunc // optional; default: hash of the key modulo the number of reduce tasks
}
```

- Keys and values are `string`. A Go string can hold arbitrary bytes, so binary records still fit.
- Map and Reduce **stream**: Map emits as many pairs as it likes, and Reduce receives its values as an
  iterator. Neither the output of one Map call nor the values of one key have to fit in memory.

### Plug-in points (`plug.go`)

| Interface | Role | Implementations |
|---|---|---|
| `Input` | Lists splits (one per map task) and reads the records of a split | `MemoryInput`; files *(planned)* |
| `Shuffle` | Stores map output by partition and serves it to reducers | `MemoryShuffle`; shared filesystem, local disk + HTTP, RAM + HTTP *(planned)* |
| `Output` | Stores the results of each reduce task | `MemoryOutput`; files *(planned)* |

Rules every implementation follows (enforced by the shared contract tests in `contract_test.go`):

- **Splits and locations are opaque strings.** Only the implementation that produced one knows what it
  means (an index, a path, a `host:port`), and strings travel over the network unchanged.
- **Writes are attempt-scoped and immutable.** Each attempt of a task writes through its own writer.
  Nothing is visible until `Commit`, which publishes atomically, and committed data is never modified.
  For a shuffle, two attempts of the same map task always get different locations.
- **One location per map task.** It covers all partitions, and reducers read
  `Shuffle.Read(location, partition)`. The coordinator stores M locations, not M×R.
- **`Durable()`** says whether committed map output survives the death of the worker that wrote it.
  The in-memory shuffle is durable, because the data belongs to the process.

### Coordinator (`coordinator.go`)

Keeps one record per map task and per reduce task, protected by a single mutex.

```mermaid
stateDiagram-v2
    [*] --> idle
    idle --> running: handed out (attempt n)
    running --> running: timed out, handed out again (attempt n+1)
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
- **Done.** `done()` returns a channel that is closed once the last reduce task completes, so callers
  can `select` on it together with cancellation.

The coordinator is internal; the public entry point will be `RunCoordinator` *(planned)*.

## Failure handling today

| Failure | What happens |
|---|---|
| Worker crashes mid-task | Its attempt times out and the task is handed out again. |
| Worker is slow, not dead | Its task is handed out again after the timeout. Whichever attempt completes first wins; the other's output is ignored. |
| Duplicate or late completion report | Ignored. |
| Coordinator crashes | The job is lost. *(Durable coordinator state is planned.)* |

Tests control time with `testing/synctest`, so timeout behaviour is tested without real waiting.

## Quality checks

Every push runs the same checks on GitHub Actions that `make check` runs locally: `gofmt`, `go vet`,
golangci-lint (its standard linters: errcheck, govet, ineffassign, staticcheck, unused) and the unit
tests with the race detector. The interfaces' contract tests and the coordinator's fake-time tests run
there too, so a broken guarantee shows up as a red build.

## Not built yet

- Worker loop and local mode (whole job in one process)
- RPC over TCP between workers and the coordinator, file input/output, shared-filesystem shuffle
- Network shuffle (map output served by the mapper), heartbeats, backup tasks for stragglers
- Chaos testing with fault injection

The directories `mr/`, `main/` and `mrapps/` hold an earlier prototype. They will be removed once the
library covers the same ground.
