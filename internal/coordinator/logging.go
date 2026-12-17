package coordinator

import (
	"context"
	"log/slog"
)

// The coordinator never writes a log record while holding its lock: a slow or
// blocked log destination would hold up every worker's call. Methods note
// records under the lock, and unlockAndLog writes them once it is released.

// logRecord is a log line noted under the lock, waiting to be written.
type logRecord struct {
	level slog.Level
	msg   string
	attrs []any
}

// note keeps a record to write when the lock is released. The caller holds c.mu.
func (c *Coordinator) note(level slog.Level, msg string, attrs ...any) {
	c.toLog = append(c.toLog, logRecord{level: level, msg: msg, attrs: attrs})
}

// unlockAndLog releases c.mu, then writes the records noted while it was held.
func (c *Coordinator) unlockAndLog() {
	records := c.toLog
	c.toLog = nil
	c.mu.Unlock()
	for _, r := range records {
		c.logger.Log(context.Background(), r.level, r.msg, r.attrs...)
	}
}

// taskAttrs are the attributes of every line about one attempt of a task.
func taskAttrs(kind TaskKind, task, attempt int, worker string) []any {
	return []any{"kind", kind.String(), "task", task, "attempt", attempt, "worker", worker}
}

// orDiscard returns logger, or a logger that writes nowhere if it is nil.
func orDiscard(logger *slog.Logger) *slog.Logger {
	if logger == nil {
		return slog.New(slog.DiscardHandler)
	}
	return logger
}
