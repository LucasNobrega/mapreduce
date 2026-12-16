package mr

// RPC messages between workers and the coordinator.
// Field names must be exported: net/rpc encodes with gob, which silently drops the rest.

type TaskType int

const (
	MapTask TaskType = iota + 1
	ReduceTask
	SleepTask
	ExitTask
)

type TaskRequest struct {
}

type TaskDesignation struct {
	Task       TaskType
	TaskNumber int
	Filename   string
	Buckets    int
	NMap       int
}

type TaskCompleted struct {
	Task       TaskType
	TaskNumber int
}

type TaskCompletedAck struct {
}
