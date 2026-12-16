package mr

//
// RPC definitions.
//
// remember to capitalize all names.
//

//
// example to show how to declare the arguments
// and reply for an RPC.
//

type ExampleArgs struct {
	X int
}

type ExampleReply struct {
	Y int
}

// Add your RPC definitions here.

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
