package coordinator

// Assignment is the coordinator's answer to a worker asking for work.
type Assignment struct {
	Kind    TaskKind
	Task    int
	Attempt int

	Split   string // map: the input split to read
	NReduce int    // map: how many partitions to write

	Locations []string // reduce: where each map task's output was committed, by map task
}
