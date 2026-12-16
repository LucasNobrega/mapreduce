package coordinator

// Failure is a worker's report that one attempt of a task has failed.
type Failure struct {
	Kind    TaskKind
	Task    int
	Attempt int
	Err     string // a string, because error values don't survive the trip over RPC
	Worker  string // who ran the attempt, for the log
}
