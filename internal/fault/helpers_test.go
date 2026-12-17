package fault_test

import (
	"context"
	"errors"
	"testing"

	"github.com/LucasNobrega/mapreduce"
	"github.com/LucasNobrega/mapreduce/internal/coordinator"
)

var (
	ctx           = context.Background()
	mapAssignment = coordinator.Assignment{Kind: coordinator.MapTask, Task: 0, Attempt: 0, Split: "0", NReduce: 1}
	completion    = coordinator.Completion{Kind: coordinator.MapTask, Task: 0, Attempt: 0, Location: "location", Worker: "w"}
	failure       = coordinator.Failure{Kind: coordinator.MapTask, Task: 0, Attempt: 0, Err: "boom", Worker: "w"}
	record        = mapreduce.KeyValue{Key: "k", Value: "v"}
)

func mustDo(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func assertIs(t *testing.T, err, target error) {
	t.Helper()
	if !errors.Is(err, target) {
		t.Fatalf("error %v, want one wrapping %v", err, target)
	}
}

func assertCount(t *testing.T, what string, got, want int) {
	t.Helper()
	if got != want {
		t.Fatalf("%s: got %d, want %d", what, got, want)
	}
}
