package file

import (
	"bufio"
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/LucasNobrega/mapreduce"
)

// outputWriter writes one reduce attempt's results to a temporary file.
type outputWriter struct {
	file  *os.File
	buf   *bufio.Writer
	final string // where Commit renames the file to
	state writerState
}

func newOutputWriter(f *os.File, final string) *outputWriter {
	return &outputWriter{file: f, buf: bufio.NewWriter(f), final: final}
}

// Write appends kv as one "key<TAB>value" line. A record that can't be written
// that way (a tab or newline in the key, a newline in the value) is an error,
// rather than a line that reads back as something else.
func (w *outputWriter) Write(kv mapreduce.KeyValue) error {
	if err := w.state.checkOpen(); err != nil {
		return err
	}
	if strings.ContainsAny(kv.Key, "\t\n") || strings.Contains(kv.Value, "\n") {
		return fmt.Errorf("file output: can't write %q as a key<TAB>value line", kv)
	}
	_, err := fmt.Fprintf(w.buf, "%s\t%s\n", kv.Key, kv.Value)
	return err
}

// Commit renames the file to the reduce task's name. If another attempt
// committed first, its file is replaced, so one copy remains.
func (w *outputWriter) Commit() error {
	if err := w.state.checkOpen(); err != nil {
		return err
	}
	flushErr := w.buf.Flush()
	if err := errors.Join(flushErr, w.file.Close()); err != nil {
		w.state = aborted
		return errors.Join(err, os.Remove(w.file.Name()))
	}
	if err := os.Rename(w.file.Name(), w.final); err != nil {
		w.state = aborted
		return errors.Join(err, os.Remove(w.file.Name()))
	}
	w.state = committed
	return nil
}

// Abort removes the temporary file.
func (w *outputWriter) Abort() error {
	if w.state != open {
		return nil
	}
	w.state = aborted
	closeErr := w.file.Close()
	return errors.Join(closeErr, os.Remove(w.file.Name()))
}
