package memory

import "errors"

// writerState is where a writer is in its life: open -> committed or aborted.
type writerState int

const (
	open writerState = iota
	committed
	aborted
)

var errWriterClosed = errors.New("memory: writer already committed or aborted")

func (s writerState) checkOpen() error {
	if s != open {
		return errWriterClosed
	}
	return nil
}
