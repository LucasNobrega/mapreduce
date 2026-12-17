package coordinator

// Completion is a worker's report that one attempt of a task has finished.
type Completion struct {
	Kind     TaskKind
	Task     int
	Attempt  int
	Location string // map: where the attempt's output was committed
	Worker   string // who ran the attempt, for the log
}
