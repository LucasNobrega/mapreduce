package file_test

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/LucasNobrega/mapreduce"
	"github.com/LucasNobrega/mapreduce/file"
	"github.com/LucasNobrega/mapreduce/plugtest"
)

func TestInput(t *testing.T) {
	plugtest.TestInput(t, newInputForTest)
}

// newInputForTest writes each split as a file of one value per line.
func newInputForTest(t *testing.T, splits [][]string) mapreduce.Input {
	dir := t.TempDir()
	paths := make([]string, len(splits))
	for s, values := range splits {
		var content strings.Builder
		for _, v := range values {
			content.WriteString(v + "\n")
		}
		paths[s] = writeFile(t, dir, fmt.Sprintf("split-%d.txt", s), content.String())
	}
	return file.NewInput(paths...)
}

func TestInputHasOneSplitPerFile(t *testing.T) {
	dir := t.TempDir()
	a, b := writeFile(t, dir, "a.txt", "x\n"), writeFile(t, dir, "b.txt", "y\n")

	splits, err := file.NewInput(a, b).Splits()

	mustDo(t, err)
	if !slices.Equal(splits, []string{a, b}) {
		t.Fatalf("splits = %q, want %q", splits, []string{a, b})
	}
}

func TestInputReadsLinesKeyedByByteOffset(t *testing.T) {
	path := writeFile(t, t.TempDir(), "in.txt", "ab\ncd\r\n\nlast")

	got, err := collect(file.NewInput(path).Read(path))

	mustDo(t, err)
	assertRecords(t, got, []mapreduce.KeyValue{
		{Key: path + ":0", Value: "ab"},
		{Key: path + ":3", Value: "cd"},
		{Key: path + ":7", Value: ""},
		{Key: path + ":8", Value: "last"},
	})
}

func TestInputReadsLongLines(t *testing.T) {
	long := strings.Repeat("x", 1<<20)
	path := writeFile(t, t.TempDir(), "long.txt", long+"\nshort\n")

	got, err := collect(file.NewInput(path).Read(path))

	mustDo(t, err)
	if len(got) != 2 || got[0].Value != long || got[1].Value != "short" {
		t.Fatalf("got %d records, want the 1 MiB line and then \"short\"", len(got))
	}
}

// A split can come over the network: the Input must only open its own files.
func TestInputRefusesASplitItWasNotGiven(t *testing.T) {
	dir := t.TempDir()
	mine, other := writeFile(t, dir, "mine.txt", "x\n"), writeFile(t, dir, "other.txt", "secret\n")

	if _, err := collect(file.NewInput(mine).Read(other)); err == nil {
		t.Fatal("reading a file that isn't one of the input's splits: got no error")
	}
}

func TestInputReportsAMissingFile(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "missing.txt")

	if _, err := collect(file.NewInput(missing).Read(missing)); err == nil {
		t.Fatal("reading a missing file: got no error")
	}
}

func writeFile(t *testing.T, dir, name, content string) string {
	t.Helper()
	path := filepath.Join(dir, name)
	mustDo(t, os.WriteFile(path, []byte(content), 0o600))
	return path
}
