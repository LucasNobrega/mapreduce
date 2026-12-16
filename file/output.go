package file

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/LucasNobrega/mapreduce"
)

// Output is a mapreduce.Output that writes each reduce task's results to a file
// named part-<task, 5 digits> in a directory, one "key<TAB>value" line per
// record, like Hadoop's TextOutputFormat.
type Output struct {
	dir string
}

// NewOutput returns an Output in dir, creating dir if needed.
func NewOutput(dir string) (*Output, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	return &Output{dir: dir}, nil
}

// Create starts the attempt's results in a temporary file, which Commit
// renames to the reduce task's file.
func (o *Output) Create(reduceTask, attempt int) (mapreduce.OutputWriter, error) {
	final := resultFileName(reduceTask)
	f, err := os.CreateTemp(o.dir, fmt.Sprintf(".tmp-%s-%d-*", final, attempt))
	if err != nil {
		return nil, err
	}
	// CreateTemp makes it private to this user, unlike any other results file.
	if err := f.Chmod(0o644); err != nil {
		return nil, errors.Join(err, f.Close(), os.Remove(f.Name()))
	}
	return newOutputWriter(f, filepath.Join(o.dir, final)), nil
}

// RemoveTemp removes the temporary files of attempts that never committed or
// aborted, such as those of workers that crashed mid-task. Call it once the job
// is over: an attempt still running would lose its file.
func (o *Output) RemoveTemp() error {
	temps, err := filepath.Glob(filepath.Join(o.dir, ".tmp-*"))
	if err != nil {
		return err
	}
	var errs []error
	for _, temp := range temps {
		errs = append(errs, os.Remove(temp))
	}
	return errors.Join(errs...)
}
