package file_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/LucasNobrega/mapreduce"
	"github.com/LucasNobrega/mapreduce/file"
	"github.com/LucasNobrega/mapreduce/plugtest"
)

func TestShuffle(t *testing.T) {
	plugtest.TestShuffle(t, newShuffleForTest)
}

func TestShuffleIsDurable(t *testing.T) {
	// The files outlive the worker process that wrote them.
	if !newShuffle(t, t.TempDir()).Durable() {
		t.Fatal("Shuffle.Durable() = false, want true")
	}
}

// Workers are separate processes: each opens the shared directory itself.
func TestShuffleReadsWhatAnotherProcessWrote(t *testing.T) {
	dir := t.TempDir()
	records := []mapreduce.KeyValue{{Key: "a", Value: "1"}, {Key: "b", Value: "2"}}
	location := writePartition(t, newShuffle(t, dir), 3, 1, records)

	got, err := collect(newShuffle(t, dir).Read(location, 0))

	mustDo(t, err)
	assertRecords(t, got, records)
}

func TestShuffleKeepsAnyBytes(t *testing.T) {
	s := newShuffle(t, t.TempDir())
	records := []mapreduce.KeyValue{
		{Key: "", Value: ""},
		{Key: "tab\there\nnewline", Value: "\x00\xff\xfe not UTF-8"},
		{Key: strings.Repeat("k", 1000), Value: strings.Repeat("v", 100_000)},
	}
	location := writePartition(t, s, 0, 0, records)

	got, err := collect(s.Read(location, 0))

	mustDo(t, err)
	assertRecords(t, got, records)
}

func TestShufflePublishesNothingBeforeCommit(t *testing.T) {
	dir := t.TempDir()
	w, err := newShuffle(t, dir).Create(0, 0)
	mustDo(t, err)
	mustDo(t, w.Write(0, mapreduce.KeyValue{Key: "a", Value: "1"}))

	assertNoEntry(t, dir, "map-")

	location, err := w.Commit()
	mustDo(t, err)
	assertEntries(t, dir, location)
}

func TestShuffleAbortLeavesNothingBehind(t *testing.T) {
	dir := t.TempDir()
	w, err := newShuffle(t, dir).Create(0, 0)
	mustDo(t, err)
	mustDo(t, w.Write(0, mapreduce.KeyValue{Key: "a", Value: "1"}))
	mustDo(t, w.Write(1, mapreduce.KeyValue{Key: "b", Value: "2"}))

	mustDo(t, w.Abort())

	assertEntries(t, dir)
}

// A write fails halfway (here: the disk refuses a new file), and the worker
// aborts the attempt, as it does after any error.
func TestShuffleFailedWriteThenAbortLeavesNothingBehind(t *testing.T) {
	dir := t.TempDir()
	w, err := newShuffle(t, dir).Create(0, 0)
	mustDo(t, err)
	mustDo(t, w.Write(0, mapreduce.KeyValue{Key: "a", Value: "1"}))
	temp := onlyEntry(t, dir)
	mustDo(t, os.Chmod(filepath.Join(dir, temp), 0o500)) // no new files in the attempt's directory

	writeErr := w.Write(1, mapreduce.KeyValue{Key: "b", Value: "2"})

	mustDo(t, os.Chmod(filepath.Join(dir, temp), 0o700))
	if writeErr == nil {
		t.Skip("the directory accepted a new file anyway (running as root?)")
	}
	mustDo(t, w.Abort())
	assertEntries(t, dir)
}

func TestShuffleRefusesALocationOutsideItsDirectory(t *testing.T) {
	dir := t.TempDir()
	s := newShuffle(t, filepath.Join(dir, "shuffle"))
	secret := filepath.Join(dir, "secret")
	mustDo(t, os.MkdirAll(secret, 0o700))
	mustDo(t, os.WriteFile(filepath.Join(secret, "part-0"), []byte("x"), 0o600))

	for _, location := range []string{"../secret", secret, "map-0-0/..", ""} {
		if _, err := collect(s.Read(location, 0)); err == nil {
			t.Errorf("Read(%q): got no error", location)
		}
	}
}

// A file cut anywhere inside a record (in a length, in the key, between key
// and value, in the value) is an error, never a shorter partition.
func TestShuffleReportsATruncatedFile(t *testing.T) {
	dir := t.TempDir()
	s := newShuffle(t, dir)
	location := writePartition(t, s, 0, 0, []mapreduce.KeyValue{{Key: "key", Value: "value"}})
	part := filepath.Join(dir, location, onlyEntry(t, filepath.Join(dir, location)))
	whole, err := os.ReadFile(part)
	mustDo(t, err)

	for size := 1; size < len(whole); size++ {
		mustDo(t, os.WriteFile(part, whole[:size], 0o644))
		if got, err := collect(s.Read(location, 0)); err == nil {
			t.Errorf("file cut to %d of %d bytes read as %q, want an error", size, len(whole), got)
		}
	}
}

func TestShuffleReportsALocationNeverCommitted(t *testing.T) {
	s := newShuffle(t, t.TempDir())
	writePartition(t, s, 0, 0, nil)

	if _, err := collect(s.Read("map-9-9", 0)); err == nil {
		t.Fatal("reading a well-formed location that was never committed: got no error")
	}
}

func newShuffleForTest(t *testing.T) mapreduce.Shuffle {
	return newShuffle(t, t.TempDir())
}

func newShuffle(t *testing.T, dir string) *file.Shuffle {
	t.Helper()
	s, err := file.NewShuffle(dir)
	mustDo(t, err)
	return s
}

// writePartition commits records as partition 0 of one map attempt, and returns the location.
func writePartition(t *testing.T, s mapreduce.Shuffle, mapTask, attempt int, records []mapreduce.KeyValue) string {
	t.Helper()
	w, err := s.Create(mapTask, attempt)
	mustDo(t, err)
	for _, kv := range records {
		mustDo(t, w.Write(0, kv))
	}
	location, err := w.Commit()
	mustDo(t, err)
	return location
}

// Workers can run as different users on the shared filesystem: committed map
// output must be readable by them, not only by the worker that wrote it.
func TestShuffleOutputIsReadableByEveryone(t *testing.T) {
	dir := t.TempDir()
	location := writePartition(t, newShuffle(t, dir), 0, 0, []mapreduce.KeyValue{{Key: "a", Value: "1"}})

	assertMode(t, filepath.Join(dir, location), 0o755)
	assertMode(t, filepath.Join(dir, location, onlyEntry(t, filepath.Join(dir, location))), 0o644)
}
