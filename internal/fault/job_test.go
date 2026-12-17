package fault_test

import (
	"context"
	"fmt"
	"iter"
	"maps"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/LucasNobrega/mapreduce"
	"github.com/LucasNobrega/mapreduce/internal/coordinator"
	"github.com/LucasNobrega/mapreduce/internal/fault"
	"github.com/LucasNobrega/mapreduce/internal/worker"
	"github.com/LucasNobrega/mapreduce/memory"
)

var wordCount = mapreduce.Job{Map: countWords, Reduce: countValues}

func countWords(ctx context.Context, key, value string, emit func(key, value string)) error {
	for word := range strings.FieldsSeq(value) {
		emit(word, "1")
	}
	return nil
}

func countValues(ctx context.Context, key string, values iter.Seq[string], emit func(value string)) error {
	n := 0
	for range values {
		n++
	}
	emit(strconv.Itoa(n))
	return nil
}

// The wrappers compose with the real coordinator and workers: one worker dies
// mid-write, the others lose and delay calls and fail some reads and writes,
// and the job still gets every count right.
func TestAJobFinishesThroughInjectedFaults(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		input := memory.NewInput(
			[]mapreduce.KeyValue{{Key: "0", Value: "a b a"}, {Key: "1", Value: "c a"}},
			[]mapreduce.KeyValue{{Key: "2", Value: "b b c"}},
			[]mapreduce.KeyValue{{Key: "3", Value: "d"}},
		)
		splits, err := input.Splits()
		mustDo(t, err)
		c, err := coordinator.New(splits, 3, coordinator.Options{TaskTimeout: time.Second, MaxAttempts: 100})
		mustDo(t, err)
		shuffle, output := memory.NewShuffle(), memory.NewOutput()
		flaky := fault.Rates{DropRequest: 0.1, DropReply: 0.1, Delay: 0.3, MaxDelay: 2 * time.Second, WriteError: 0.05, ReadError: 0.05}

		var workers sync.WaitGroup
		errs := make([]error, 4)
		for i := range errs {
			rates := flaky
			if i == 0 {
				rates = fault.Rates{KillMidWrite: 1}
			}
			f := fault.New(rates, 42, uint64(i))
			w := &worker.Worker{
				Coordinator: f.Client(worker.LocalClient{Coordinator: c}),
				Job:         wordCount,
				Input:       input,
				Shuffle:     f.Shuffle(shuffle),
				Output:      f.Output(output),
				ID:          fmt.Sprintf("w%d", i),
			}
			workers.Go(func() { errs[i] = w.Run(ctx) })
		}
		workers.Wait()

		assertIs(t, errs[0], fault.ErrKilled)
		for _, err := range errs[1:] {
			mustDo(t, err)
		}
		mustDo(t, c.Err())
		want := map[string]string{"a": "3", "b": "3", "c": "2", "d": "1"}
		if got := results(output, 3); !maps.Equal(got, want) {
			t.Fatalf("counts:\n got  %v\n want %v", got, want)
		}
	})
}

func results(o *memory.Output, nReduce int) map[string]string {
	got := make(map[string]string)
	for r := range nReduce {
		kvs, _ := o.Result(r)
		for _, kv := range kvs {
			got[kv.Key] = kv.Value
		}
	}
	return got
}
