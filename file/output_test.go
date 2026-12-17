package file_test

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/LucasNobrega/mapreduce"
	"github.com/LucasNobrega/mapreduce/file"
	"github.com/LucasNobrega/mapreduce/plugtest"
)

func TestOutput(t *testing.T) {
	plugtest.TestOutput(t, newOutputForTest)
}

func TestOutputWritesKeyTabValueLines(t *testing.T) {
	dir := t.TempDir()
	o := newOutput(t, dir)
	w, err := o.Create(3, 0)
	mustDo(t, err)
	mustDo(t, w.Write(mapreduce.KeyValue{Key: "cat", Value: "2"}))
	mustDo(t, w.Write(mapreduce.KeyValue{Key: "dog", Value: "1"}))
	mustDo(t, w.Commit())

	content, err := os.ReadFile(filepath.Join(dir, "part-00003"))

	mustDo(t, err)
	if string(content) != "cat\t2\ndog\t1\n" {
		t.Fatalf("part-00003 holds %q, want %q", content, "cat\t2\ndog\t1\n")
	}
	assertEntries(t, dir, "part-00003")
}

func TestOutputRefusesRecordsItCannotWriteAsLines(t *testing.T) {
	cases := []mapreduce.KeyValue{
		{Key: "a\tb", Value: "1"},
		{Key: "a\nb", Value: "1"},
		{Key: "a", Value: "1\n2"},
	}
	for _, kv := range cases {
		w, err := newOutput(t, t.TempDir()).Create(0, 0)
		mustDo(t, err)
		if err := w.Write(kv); err == nil {
			t.Errorf("Write(%q): got no error", kv)
		}
		mustDo(t, w.Abort())
	}
}

func TestOutputAbortLeavesNothingBehind(t *testing.T) {
	dir := t.TempDir()
	w, err := newOutput(t, dir).Create(0, 0)
	mustDo(t, err)
	mustDo(t, w.Write(mapreduce.KeyValue{Key: "a", Value: "1"}))

	mustDo(t, w.Abort())

	assertEntries(t, dir)
}

func newOutputForTest(t *testing.T) plugtest.OutputUnderTest {
	dir := t.TempDir()
	return plugtest.OutputUnderTest{Output: newOutput(t, dir), Result: resultReader(t, dir)}
}

func newOutput(t *testing.T, dir string) *file.Output {
	t.Helper()
	o, err := file.NewOutput(dir)
	mustDo(t, err)
	return o
}

// resultReader reads a reduce task's committed file back into records.
func resultReader(t *testing.T, dir string) func(reduceTask int) ([]mapreduce.KeyValue, bool) {
	return func(reduceTask int) ([]mapreduce.KeyValue, bool) {
		content, err := os.ReadFile(filepath.Join(dir, fmt.Sprintf("part-%05d", reduceTask)))
		if errors.Is(err, fs.ErrNotExist) {
			return nil, false
		}
		mustDo(t, err)
		var kvs []mapreduce.KeyValue
		for line := range strings.Lines(string(content)) {
			key, value, _ := strings.Cut(strings.TrimSuffix(line, "\n"), "\t")
			kvs = append(kvs, mapreduce.KeyValue{Key: key, Value: value})
		}
		return kvs, true
	}
}

func TestOutputFilesAreReadableByEveryone(t *testing.T) {
	dir := t.TempDir()
	w, err := newOutput(t, dir).Create(0, 0)
	mustDo(t, err)
	mustDo(t, w.Commit())

	assertMode(t, filepath.Join(dir, "part-00000"), 0o644)
}

func TestOutputRemoveTempRemovesOnlyUnfinishedAttempts(t *testing.T) {
	dir := t.TempDir()
	o := newOutput(t, dir)
	unfinished, err := o.Create(0, 0) // a worker that died before Commit
	mustDo(t, err)
	mustDo(t, unfinished.Write(mapreduce.KeyValue{Key: "a", Value: "1"}))
	writeResult(t, o, 1, mapreduce.KeyValue{Key: "b", Value: "2"})

	mustDo(t, o.RemoveTemp())

	assertEntries(t, dir, "part-00001")
}

func writeResult(t *testing.T, o *file.Output, reduceTask int, kv mapreduce.KeyValue) {
	t.Helper()
	w, err := o.Create(reduceTask, 0)
	mustDo(t, err)
	mustDo(t, w.Write(kv))
	mustDo(t, w.Commit())
}
