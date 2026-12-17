package chaos_test

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/LucasNobrega/mapreduce"
	"github.com/LucasNobrega/mapreduce/file"
)

type fileSink struct {
	dir     string
	shuffle *file.Shuffle
	output  *file.Output
}

func newFileSink(t *testing.T, dir string) fileSink {
	t.Helper()
	shuffle, err := file.NewShuffle(filepath.Join(dir, "shuffle"))
	mustDo(t, err)
	output, err := file.NewOutput(filepath.Join(dir, "out"))
	mustDo(t, err)
	return fileSink{dir: dir, shuffle: shuffle, output: output}
}

func (s fileSink) plugins() (mapreduce.Shuffle, mapreduce.Output) {
	return s.shuffle, s.output
}

func (s fileSink) results(reduces int) ([][]byte, error) {
	results := make([][]byte, reduces)
	for r := range reduces {
		content, err := os.ReadFile(filepath.Join(s.dir, "out", partName(r)))
		if err != nil {
			return nil, fmt.Errorf("reduce task %d: %w", r, err)
		}
		results[r] = content
	}
	return results, nil
}

// cleanUp removes the shuffle directory and the output's temporary files, as
// cluster's callers do, then checks that the output directory holds the part
// files and nothing else.
func (s fileSink) cleanUp(reduces int) error {
	if err := errors.Join(os.RemoveAll(filepath.Join(s.dir, "shuffle")), s.output.RemoveTemp()); err != nil {
		return err
	}
	entries, err := os.ReadDir(filepath.Join(s.dir, "out"))
	if err != nil {
		return err
	}
	var got, want []string
	for _, e := range entries {
		got = append(got, e.Name())
	}
	for r := range reduces {
		want = append(want, partName(r))
	}
	if !slices.Equal(got, want) {
		return fmt.Errorf("output directory after cleanup: got %v, want %v", got, want)
	}
	return nil
}
