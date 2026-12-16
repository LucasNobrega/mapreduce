package file_test

import (
	"iter"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/LucasNobrega/mapreduce"
)

// collect drains an iterator, stopping at the first error.
func collect(seq iter.Seq2[mapreduce.KeyValue, error]) ([]mapreduce.KeyValue, error) {
	var kvs []mapreduce.KeyValue
	for kv, err := range seq {
		if err != nil {
			return kvs, err
		}
		kvs = append(kvs, kv)
	}
	return kvs, nil
}

// assertRecords compares records in order. nil and empty are treated as equal.
func assertRecords(t *testing.T, got, want []mapreduce.KeyValue) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Fatalf("records:\n got  %q\n want %q", got, want)
	}
}

// assertEntries checks the names in dir, ignoring order.
func assertEntries(t *testing.T, dir string, want ...string) {
	t.Helper()
	got := entries(t, dir)
	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Fatalf("%s holds %q, want %q", dir, got, want)
	}
}

func assertNoEntry(t *testing.T, dir, prefix string) {
	t.Helper()
	for _, name := range entries(t, dir) {
		if strings.HasPrefix(name, prefix) {
			t.Fatalf("%s holds %q, want nothing starting with %q", dir, name, prefix)
		}
	}
}

func onlyEntry(t *testing.T, dir string) string {
	t.Helper()
	names := entries(t, dir)
	if len(names) != 1 {
		t.Fatalf("%s holds %q, want exactly one entry", dir, names)
	}
	return names[0]
}

func entries(t *testing.T, dir string) []string {
	t.Helper()
	des, err := os.ReadDir(dir)
	mustDo(t, err)
	names := make([]string, len(des))
	for i, de := range des {
		names[i] = de.Name()
	}
	return names
}

func mustDo(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// assertMode checks a file's permission bits.
func assertMode(t *testing.T, path string, want os.FileMode) {
	t.Helper()
	info, err := os.Stat(path)
	mustDo(t, err)
	if got := info.Mode().Perm(); got != want {
		t.Fatalf("%s has mode %v, want %v", path, got, want)
	}
}
