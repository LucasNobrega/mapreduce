package chaos_test

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/LucasNobrega/mapreduce"
	"github.com/LucasNobrega/mapreduce/file"
	"github.com/LucasNobrega/mapreduce/memory"
)

// newInput holds the round's lines in memory, or writes them to one file per
// split. Both runs of a round read the same input, so record keys (which name
// files, for the file Input) are the same in both.
func newInput(t *testing.T, r round, dir string) mapreduce.Input {
	t.Helper()
	if r.files {
		return file.NewInput(writeSplits(t, r.splits, dir)...)
	}
	var splits [][]mapreduce.KeyValue
	for s, lines := range r.splits {
		records := make([]mapreduce.KeyValue, len(lines))
		for l, line := range lines {
			records[l] = mapreduce.KeyValue{Key: fmt.Sprintf("%d:%d", s, l), Value: line}
		}
		splits = append(splits, records)
	}
	return memory.NewInput(splits...)
}

func writeSplits(t *testing.T, splits [][]string, dir string) []string {
	t.Helper()
	var paths []string
	for s, lines := range splits {
		path := filepath.Join(dir, fmt.Sprintf("split-%d.txt", s))
		content := strings.Join(lines, "\n")
		if content != "" {
			content += "\n"
		}
		mustDo(t, os.WriteFile(path, []byte(content), 0o644))
		paths = append(paths, path)
	}
	return paths
}
