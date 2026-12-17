package fault_test

import (
	"testing"

	"github.com/LucasNobrega/mapreduce"
	"github.com/LucasNobrega/mapreduce/internal/fault"
	"github.com/LucasNobrega/mapreduce/memory"
	"github.com/LucasNobrega/mapreduce/plugtest"
)

func TestAShuffleWithZeroRatesKeepsTheContract(t *testing.T) {
	plugtest.TestShuffle(t, func(t *testing.T) mapreduce.Shuffle {
		return fault.New(fault.Rates{}, 1, 0).Shuffle(memory.NewShuffle())
	})
}

func TestAnOutputWithZeroRatesKeepsTheContract(t *testing.T) {
	plugtest.TestOutput(t, func(t *testing.T) plugtest.OutputUnderTest {
		output := memory.NewOutput()
		return plugtest.OutputUnderTest{Output: fault.New(fault.Rates{}, 1, 0).Output(output), Result: output.Result}
	})
}

func TestWriteErrorFailsShuffleAndOutputWrites(t *testing.T) {
	shuffle := &recordingShuffle{}
	output := &recordingOutput{}
	f := fault.New(fault.Rates{WriteError: 1}, 1, 0)
	sw, err := f.Shuffle(shuffle).Create(0, 0)
	mustDo(t, err)
	ow, err := f.Output(output).Create(0, 0)
	mustDo(t, err)

	assertIs(t, sw.Write(0, record), fault.ErrInjected)
	assertIs(t, ow.Write(record), fault.ErrInjected)

	if f.Dead() {
		t.Fatal("a write error killed the worker")
	}
	mustDo(t, sw.Abort())
	mustDo(t, ow.Abort())
	assertCount(t, "aborts that reached the plug-ins", shuffle.aborts+output.aborts, 2)
}

func TestReadErrorEndsAReadWithOneErrorPartway(t *testing.T) {
	shuffle := memory.NewShuffle()
	location := commit(t, shuffle, 10)

	partway := 0
	for seed := range uint64(50) {
		f := fault.New(fault.Rates{ReadError: 0.2}, seed, 0)
		records, errs := 0, 0
		for kv, err := range f.Shuffle(shuffle).Read(location, 0) {
			if errs > 0 {
				t.Fatalf("seed %d: yielded (%v, %v) after an error", seed, kv, err)
			}
			if err != nil {
				assertIs(t, err, fault.ErrInjected)
				errs++
				continue
			}
			records++
		}
		if errs == 1 && records > 0 {
			partway++
		}
	}
	if partway == 0 {
		t.Fatal("in 50 seeds, no read failed after some records")
	}
}

func TestReadErrorOfOneFailsTheFirstRecord(t *testing.T) {
	shuffle := memory.NewShuffle()
	location := commit(t, shuffle, 3)
	f := fault.New(fault.Rates{ReadError: 1}, 1, 0)

	var got []error
	for _, err := range f.Shuffle(shuffle).Read(location, 0) {
		got = append(got, err)
	}

	assertCount(t, "yields", len(got), 1)
	assertIs(t, got[0], fault.ErrInjected)
}

// commit writes n records to partition 0 of map task 0 and returns where.
func commit(t *testing.T, s mapreduce.Shuffle, n int) string {
	t.Helper()
	w, err := s.Create(0, 0)
	mustDo(t, err)
	for range n {
		mustDo(t, w.Write(0, record))
	}
	location, err := w.Commit()
	mustDo(t, err)
	return location
}
