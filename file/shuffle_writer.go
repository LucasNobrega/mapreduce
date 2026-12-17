package file

import (
	"bufio"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/LucasNobrega/mapreduce"
)

// shuffleWriter writes one map attempt's partitions into its temporary
// directory, one file per partition. It keeps one file open at a time: a write
// to another partition closes the current file and opens that partition's,
// appending if it was written before.
type shuffleWriter struct {
	temp     string // the temporary directory being written
	final    string // where Commit renames it to
	location string

	partition int           // the partition of the open file
	file      *os.File      // nil when no file is open
	buf       *bufio.Writer // buffers writes to file
	state     writerState
}

func (w *shuffleWriter) Write(partition int, kv mapreduce.KeyValue) error {
	if err := w.state.checkOpen(); err != nil {
		return err
	}
	if partition < 0 {
		return fmt.Errorf("file shuffle: negative partition %d", partition)
	}
	if w.file == nil || partition != w.partition {
		if err := w.switchTo(partition); err != nil {
			return err
		}
	}
	return writeRecord(w.buf, kv)
}

// Commit closes the open file and renames the temporary directory to the
// attempt's location in one step, so readers see all of the partitions or none.
func (w *shuffleWriter) Commit() (string, error) {
	if err := w.state.checkOpen(); err != nil {
		return "", err
	}
	if err := w.closeFile(); err != nil {
		return "", err
	}
	if err := os.Rename(w.temp, w.final); err != nil {
		return "", err
	}
	w.state = committed
	return w.location, nil
}

// Abort removes the temporary directory and everything in it.
func (w *shuffleWriter) Abort() error {
	if w.state != open {
		return nil
	}
	w.state = aborted
	closeErr := w.closeFile()
	return errors.Join(closeErr, os.RemoveAll(w.temp))
}

// switchTo closes the open file, if any, and opens partition's file for appending.
func (w *shuffleWriter) switchTo(partition int) error {
	if err := w.closeFile(); err != nil {
		return err
	}
	path := filepath.Join(w.temp, partitionFileName(partition))
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	w.partition, w.file, w.buf = partition, f, bufio.NewWriter(f)
	return nil
}

// closeFile flushes and closes the open file, if any.
func (w *shuffleWriter) closeFile() error {
	if w.file == nil {
		return nil
	}
	flushErr := w.buf.Flush()
	closeErr := w.file.Close()
	w.file, w.buf = nil, nil
	return errors.Join(flushErr, closeErr)
}
