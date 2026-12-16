package mr

import (
	"fmt"
	"log"
	"net"
	"net/http"
	"net/rpc"
	"os"
	"sync"
	"time"
)

type Coordinator struct {
	mapTasks    []Task
	reduceTasks []Task

	mtx sync.Mutex
}

// TaskRequest is the RPC a worker calls to get its next task.
func (c *Coordinator) TaskRequest(args *TaskRequest, reply *TaskDesignation) error {
	c.mtx.Lock()
	defer c.mtx.Unlock()

	// Pick the current phase: all maps must finish before any reduce starts.
	var tasks []Task
	var kind TaskType
	switch {
	case !c.allCompleted(c.mapTasks):
		tasks, kind = c.mapTasks, MapTask
	case !c.allCompleted(c.reduceTasks):
		tasks, kind = c.reduceTasks, ReduceTask
	default:
		*reply = TaskDesignation{Task: ExitTask}
		return nil
	}

	// Nothing to hand out means the rest of this phase is still running.
	if !c.assign(tasks, kind, reply) {
		*reply = TaskDesignation{Task: SleepTask}
	}
	return nil
}

// assign hands out the first idle or timed-out task in tasks and marks it Running.
// Returns false if there is nothing to hand out. Caller must hold c.mtx.
func (c *Coordinator) assign(tasks []Task, kind TaskType, reply *TaskDesignation) bool {
	for i := range tasks {
		t := &tasks[i]
		if t.State == Idle || (t.State == Running && time.Since(t.Start) > taskTimeout) {
			*reply = TaskDesignation{
				Task:       kind,
				TaskNumber: i,
				Filename:   t.FileName, // empty for reduce tasks
				Buckets:    len(c.reduceTasks),
				NMap:       len(c.mapTasks),
			}
			t.State = Running
			t.Start = time.Now()
			return true
		}
	}
	return false
}

// allCompleted reports whether every task in tasks is Completed. Caller must hold c.mtx.
func (c *Coordinator) allCompleted(tasks []Task) bool {
	for i := range tasks {
		if tasks[i].State != Completed {
			return false
		}
	}
	return true
}

func (c *Coordinator) TaskCompleted(args *TaskCompleted, reply *TaskCompletedAck) error {
	c.mtx.Lock()
	defer c.mtx.Unlock()

	var tasks []Task
	switch args.Task {
	case MapTask:
		tasks = c.mapTasks
	case ReduceTask:
		tasks = c.reduceTasks
	default:
		return fmt.Errorf("TaskCompleted: unexpected task type %d", args.Task)
	}
	if args.TaskNumber < 0 || args.TaskNumber >= len(tasks) {
		return fmt.Errorf("TaskCompleted: task number %d out of range", args.TaskNumber)
	}

	// A late report from a worker we already gave up on is fine: its output
	// was committed with an atomic rename and is identical to the retry's.
	tasks[args.TaskNumber].State = Completed
	return nil
}

// start a thread that listens for RPCs from worker.go
func (c *Coordinator) server(sockname string) {
	rpc.Register(c)
	rpc.HandleHTTP()
	os.Remove(sockname)
	l, e := net.Listen("unix", sockname)
	if e != nil {
		log.Fatalf("listen error %s: %v", sockname, e)
	}
	go http.Serve(l, nil)
}

// main/mrcoordinator.go calls Done() periodically to find out
// if the entire job has finished.
func (c *Coordinator) Done() bool {
	c.mtx.Lock()
	defer c.mtx.Unlock()
	return c.allCompleted(c.reduceTasks)
}

// create a Coordinator.
// main/mrcoordinator.go calls this function.
// nReduce is the number of reduce tasks to use.
func MakeCoordinator(sockname string, files []string, nReduce int) *Coordinator {
	c := Coordinator{}

	c.mapTasks = make([]Task, len(files))
	c.reduceTasks = make([]Task, nReduce)

	for i := 0; i < len(c.mapTasks); i++ {
		c.mapTasks[i].FileName = files[i]
		c.mapTasks[i].State = Idle
	}

	c.server(sockname)
	return &c
}

// A Running task older than this is assumed to belong to a dead worker and is handed out again.
const taskTimeout = 10 * time.Second

// State is where a task is in its life: Idle -> Running -> Completed.
// A Running task that times out goes back to Idle.
type State int

const (
	Idle State = iota
	Running
	Completed
)

// Task is the coordinator's bookkeeping for one map or reduce task.
// FileName is the input file, used by map tasks only.
type Task struct {
	Start    time.Time
	State    State
	FileName string
}
