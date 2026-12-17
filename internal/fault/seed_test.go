package fault_test

import (
	"slices"
	"testing"

	"github.com/LucasNobrega/mapreduce/internal/fault"
)

func TestTheSameSeedAndStreamGiveTheSameFaults(t *testing.T) {
	first := dropPattern(fault.New(fault.Rates{DropRequest: 0.5}, 7, 3))
	second := dropPattern(fault.New(fault.Rates{DropRequest: 0.5}, 7, 3))

	if !slices.Equal(first, second) {
		t.Fatalf("same seed, different faults:\n %v\n %v", first, second)
	}
	if !slices.Contains(first, true) || !slices.Contains(first, false) {
		t.Fatalf("with a rate of 0.5, want both dropped and delivered calls: %v", first)
	}
}

func TestDifferentStreamsGiveDifferentFaults(t *testing.T) {
	worker3 := dropPattern(fault.New(fault.Rates{DropRequest: 0.5}, 7, 3))
	worker4 := dropPattern(fault.New(fault.Rates{DropRequest: 0.5}, 7, 4))

	if slices.Equal(worker3, worker4) {
		t.Fatal("two workers of one seed got the same faults")
	}
}

// dropPattern makes 100 calls and says which were dropped.
func dropPattern(f *fault.Injector) []bool {
	client := f.Client(&recordingClient{assignment: mapAssignment})
	dropped := make([]bool, 100)
	for i := range dropped {
		dropped[i] = client.ReportCompletion(ctx, completion) != nil
	}
	return dropped
}
