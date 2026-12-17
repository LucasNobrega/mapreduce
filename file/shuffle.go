package file

import (
	"errors"
	"fmt"
	"io/fs"
	"iter"
	"os"
	"path/filepath"

	"github.com/LucasNobrega/mapreduce"
)

// Shuffle is a mapreduce.Shuffle in a directory on a shared filesystem. Each
// map attempt writes its partitions as files in a directory of its own, named
// map-<task>-<attempt>, which is also its location. Every worker opens the same
// directory with NewShuffle.
//
// Leftovers (the output of attempts that lost, or of workers that crashed
// mid-task) stay in the directory until it is removed, once the job is over.
type Shuffle struct {
	dir string
}

// NewShuffle returns a Shuffle in dir, creating dir if needed.
func NewShuffle(dir string) (*Shuffle, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	return &Shuffle{dir: dir}, nil
}

// Create starts the attempt's output in a temporary directory, which Commit
// renames to the attempt's location.
func (s *Shuffle) Create(mapTask, attempt int) (mapreduce.ShuffleWriter, error) {
	final := attemptDirName(mapTask, attempt)
	temp, err := os.MkdirTemp(s.dir, ".tmp-"+final+"-*")
	if err != nil {
		return nil, err
	}
	// MkdirTemp makes it private to this user; workers may run as other users.
	if err := os.Chmod(temp, 0o755); err != nil {
		return nil, errors.Join(err, os.Remove(temp))
	}
	return &shuffleWriter{temp: temp, final: filepath.Join(s.dir, final), location: final}, nil
}

// Read yields one partition of the output committed at location. A partition
// the attempt wrote nothing to has no file, and reads as empty.
func (s *Shuffle) Read(location string, partition int) iter.Seq2[mapreduce.KeyValue, error] {
	if !isAttemptDirName(location) {
		return yieldError(fmt.Errorf("file shuffle: %q is not a location of this shuffle", location))
	}
	dir := filepath.Join(s.dir, location)
	if _, err := os.Stat(dir); err != nil {
		return yieldError(fmt.Errorf("file shuffle: unknown location %q: %w", location, err))
	}
	path := filepath.Join(dir, partitionFileName(partition))
	if _, err := os.Stat(path); errors.Is(err, fs.ErrNotExist) {
		return yieldNothing
	}
	return readRecords(path)
}

// Durable is true: the files outlive the worker process that wrote them.
func (s *Shuffle) Durable() bool {
	return true
}
