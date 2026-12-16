// Package logtest captures what a *slog.Logger writes, so tests can check
// which records were logged and with which attributes.
package logtest

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
)

// Buffer holds the JSON lines a logger from New writes. It is safe to read
// while other goroutines log.
type Buffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

// Record is one logged line: "level", "msg" and every attribute, by key.
type Record map[string]any

// New returns a logger that records every level, Debug included, into a Buffer.
func New() (*slog.Logger, *Buffer) {
	b := &Buffer{}
	return slog.New(slog.NewJSONHandler(b, &slog.HandlerOptions{Level: slog.LevelDebug})), b
}

func (b *Buffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

// Records returns everything logged so far, oldest first.
func (b *Buffer) Records(t *testing.T) []Record {
	t.Helper()
	b.mu.Lock()
	defer b.mu.Unlock()
	var records []Record
	for line := range strings.Lines(b.buf.String()) {
		var r Record
		if err := json.Unmarshal([]byte(line), &r); err != nil {
			t.Fatalf("log line %q: %v", line, err)
		}
		records = append(records, r)
	}
	return records
}

// Find returns the records with message msg, oldest first.
func (b *Buffer) Find(t *testing.T, msg string) []Record {
	t.Helper()
	var found []Record
	for _, r := range b.Records(t) {
		if r["msg"] == msg {
			found = append(found, r)
		}
	}
	return found
}

// Only returns the one record with message msg, and fails if there are more or none.
func (b *Buffer) Only(t *testing.T, msg string) Record {
	t.Helper()
	found := b.Find(t, msg)
	if len(found) != 1 {
		t.Fatalf("%d records %q, want 1; everything logged:\n%v", len(found), msg, b.Records(t))
	}
	return found[0]
}

// AssertAttrs checks that r has each of want's keys with that value, compared
// as text, so a want of 3 matches the 3 that JSON gives back as a float.
func AssertAttrs(t *testing.T, r Record, want map[string]any) {
	t.Helper()
	for key, value := range want {
		got, ok := r[key]
		if !ok || fmt.Sprint(got) != fmt.Sprint(value) {
			t.Errorf("record %q: %s = %v, want %v (record: %v)", r["msg"], key, got, value, r)
		}
	}
}
