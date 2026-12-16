package memory

import (
	"testing"

	"github.com/LucasNobrega/mapreduce/plugtest"
)

func TestOutput(t *testing.T) {
	plugtest.TestOutput(t, newOutputForTest)
}

func newOutputForTest(*testing.T) plugtest.OutputUnderTest {
	out := NewOutput()
	return plugtest.OutputUnderTest{Output: out, Result: out.Result}
}
