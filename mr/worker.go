package mr

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"io"
	"log"
	"net/rpc"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

// Map functions return a slice of KeyValue.
type KeyValue struct {
	Key   string
	Value string
}

// use ihash(key) % NReduce to choose the reduce
// task number for each KeyValue emitted by Map.
func ihash(key string) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() & 0x7fffffff)
}

var coordSockName string // socket for coordinator

// How long a worker waits before asking again when there is no task for it.
const sleepInterval = 100 * time.Millisecond

// Worker asks the coordinator for tasks and runs them until the job is over.
// main/mrworker.go calls this function.
func Worker(sockname string, mapf func(string, string) []KeyValue,
	reducef func(string, []string) string) {

	coordSockName = sockname

	for {
		task, ok := requestTask()
		if !ok {
			return // the coordinator is gone, so the job is over
		}

		switch task.Task {
		case MapTask:
			reportResult(task, doMap(task, mapf))
		case ReduceTask:
			reportResult(task, doReduce(task, reducef))
		case SleepTask:
			time.Sleep(sleepInterval)
		case ExitTask:
			return
		default:
			log.Fatalf("unexpected task type %d", task.Task)
		}
	}
}

// doMap reads one input file, runs Map on it, and splits the output into
// one intermediate file per reduce task.
func doMap(task TaskDesignation, mapf func(string, string) []KeyValue) error {
	content, err := os.ReadFile(task.Filename)
	if err != nil {
		return err
	}

	kvs := mapf(task.Filename, string(content))

	for y, bucket := range partition(kvs, task.Buckets) {
		if err := writeKVs(intermediateName(task.TaskNumber, y), bucket); err != nil {
			return err
		}
	}
	return nil
}

// doReduce collects its bucket from every map task's output, sorts it by key,
// and runs Reduce once per key.
func doReduce(task TaskDesignation, reducef func(string, []string) string) error {
	kvs, err := readBucket(task.TaskNumber, task.NMap)
	if err != nil {
		return err
	}

	sortByKey(kvs)

	return writeFileAtomic(outputName(task.TaskNumber), applyReduce(kvs, reducef))
}

// ************** Talking to the coordinator *********

// requestTask asks the coordinator for work. It returns false if the coordinator can't be reached.
func requestTask() (TaskDesignation, bool) {
	// A fresh reply on every call: gob does not overwrite fields whose new value
	// is the zero value, so a reused struct could keep a stale TaskNumber.
	var task TaskDesignation
	ok := call("Coordinator.TaskRequest", &TaskRequest{}, &task)
	return task, ok
}

// reportResult tells the coordinator that a task succeeded. A failed task is
// only logged: the coordinator hands it out again after its timeout, exactly as
// if this worker had crashed. If the report itself fails, the next requestTask
// fails too and the worker exits.
func reportResult(task TaskDesignation, err error) {
	if err != nil {
		log.Printf("task %d (type %d) failed: %v", task.TaskNumber, task.Task, err)
		return
	}
	call("Coordinator.TaskCompleted", &TaskCompleted{Task: task.Task, TaskNumber: task.TaskNumber}, &TaskCompletedAck{})
}

// send an RPC request to the coordinator, wait for the response.
// usually returns true.
// returns false if something goes wrong.
func call(rpcname string, args interface{}, reply interface{}) bool {
	// c, err := rpc.DialHTTP("tcp", "127.0.0.1"+":1234")
	c, err := rpc.DialHTTP("unix", coordSockName)
	if err != nil {
		return false // coordinator not reachable; the caller decides what that means
	}
	defer c.Close()

	if err := c.Call(rpcname, args, reply); err == nil {
		return true
	}
	log.Printf("%d: call failed err %v", os.Getpid(), err)
	return false
}

// ********************** Map and reduce steps ******************

// partition splits kvs into n buckets by ihash(key) % n. It always returns all
// n buckets, empty ones included: reducer Y expects a file from every map task.
func partition(kvs []KeyValue, n int) [][]KeyValue {
	buckets := make([][]KeyValue, n)
	for _, kv := range kvs {
		y := ihash(kv.Key) % n
		buckets[y] = append(buckets[y], kv)
	}
	return buckets
}

func sortByKey(kvs []KeyValue) {
	slices.SortFunc(kvs, compareKeys)
}

func compareKeys(a, b KeyValue) int {
	return strings.Compare(a.Key, b.Key)
}

// applyReduce calls reducef once per distinct key in kvs, which must be sorted
// by key, and returns the output lines. Same grouping as mrsequential.go.
func applyReduce(kvs []KeyValue, reducef func(string, []string) string) []byte {
	var buf bytes.Buffer
	for i := 0; i < len(kvs); {
		j := i + 1
		for j < len(kvs) && kvs[j].Key == kvs[i].Key {
			j++
		}
		values := make([]string, 0, j-i)
		for _, kv := range kvs[i:j] {
			values = append(values, kv.Value)
		}
		// The tests compare this format byte for byte.
		fmt.Fprintf(&buf, "%v %v\n", kvs[i].Key, reducef(kvs[i].Key, values))
		i = j
	}
	return buf.Bytes()
}

// ********************** Files **********************

// intermediateName is the file map task x writes for reduce task y.
func intermediateName(x, y int) string {
	return fmt.Sprintf("mr-%d-%d", x, y)
}

// outputName is the final output file of reduce task y.
func outputName(y int) string {
	return fmt.Sprintf("mr-out-%d", y)
}

// readBucket gathers bucket y from the output of all nMap map tasks.
func readBucket(y, nMap int) ([]KeyValue, error) {
	var kvs []KeyValue
	for x := 0; x < nMap; x++ {
		got, err := readKVs(intermediateName(x, y))
		if err != nil {
			return nil, err
		}
		kvs = append(kvs, got...)
	}
	return kvs, nil
}

// writeKVs atomically writes kvs to name, one JSON object per line.
func writeKVs(name string, kvs []KeyValue) error {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	for _, kv := range kvs {
		if err := enc.Encode(&kv); err != nil {
			return err
		}
	}
	return writeFileAtomic(name, buf.Bytes())
}

// readKVs decodes every KeyValue in a file written by writeKVs.
func readKVs(name string) ([]KeyValue, error) {
	f, err := os.Open(name)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	var kvs []KeyValue
	dec := json.NewDecoder(bufio.NewReader(f))
	for {
		var kv KeyValue
		if err := dec.Decode(&kv); err == io.EOF {
			return kvs, nil
		} else if err != nil {
			return nil, fmt.Errorf("%s: %w", name, err)
		}
		kvs = append(kvs, kv)
	}
}

// writeFileAtomic writes data to name through a temp file in the same directory
// and a rename, so readers see either no file or the complete one, never a
// partial file from a crashed worker. The temp file must be on the same
// filesystem, or the rename fails or is not atomic.
// ponytail: whole file is built in memory first; stream to the temp file if outputs outgrow RAM (Phase 2.5).
func writeFileAtomic(name string, data []byte) error {
	f, err := os.CreateTemp(filepath.Dir(name), "mr-tmp-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name()) // cleans up on failure; a no-op after the rename

	if _, err := f.Write(data); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil { // a failed write can surface only here
		return err
	}
	return os.Rename(f.Name(), name)
}
