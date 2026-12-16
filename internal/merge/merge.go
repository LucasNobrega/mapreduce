// Package merge merges streams of records, each sorted by key, into one stream
// sorted by key (a k-way merge).
package merge

import (
	"container/heap"
	"fmt"
	"iter"

	"github.com/LucasNobrega/mapreduce"
)

// Merge holds one record per stream, so its memory does not grow with the size
// of the streams. Records with equal keys come out in stream order, so the
// result does not depend on timing.
type Merge struct {
	heads streamHeap // the next record of every stream that has one, smallest key on top
	err   error      // the first error a stream returned; the merge ends there
}

func New(streams []iter.Seq2[mapreduce.KeyValue, error]) *Merge {
	m := &Merge{}
	for i, stream := range streams {
		next, stop := iter.Pull2(stream)
		m.advance(&head{stream: i, next: next, stop: stop})
	}
	return m
}

// NextKey returns the key of the next record, or false once every stream is
// exhausted or one has failed.
func (m *Merge) NextKey() (string, bool) {
	if m.err != nil || len(m.heads) == 0 {
		return "", false
	}
	return m.heads[0].kv.Key, true
}

// ValuesOf yields the values of the records with this key at the front of the merge.
func (m *Merge) ValuesOf(key string) iter.Seq[string] {
	return keyValues{merge: m, key: key}.all
}

// SkipKey drops the remaining records with this key.
func (m *Merge) SkipKey(key string) {
	for m.hasKey(key) {
		m.take()
	}
}

// Err returns the first error a stream returned, or nil.
func (m *Merge) Err() error {
	return m.err
}

// Close stops every stream that hasn't finished.
func (m *Merge) Close() {
	for _, h := range m.heads {
		h.stop()
	}
	m.heads = nil
}

func (m *Merge) hasKey(key string) bool {
	next, ok := m.NextKey()
	return ok && next == key
}

// take removes the next record and pulls the following one from its stream.
func (m *Merge) take() mapreduce.KeyValue {
	h := heap.Pop(&m.heads).(*head)
	kv := h.kv
	m.advance(h)
	return kv
}

// advance pulls the next record of h's stream and puts h back on the heap,
// unless the stream has ended or failed.
func (m *Merge) advance(h *head) {
	kv, err, ok := h.next()
	switch {
	case !ok:
		h.stop()
	case err != nil:
		m.fail(h, err)
	case kv.Key < h.kv.Key:
		m.fail(h, fmt.Errorf("merge: stream %d is not sorted: %q after %q", h.stream, kv.Key, h.kv.Key))
	default:
		h.kv = kv
		heap.Push(&m.heads, h)
	}
}

func (m *Merge) fail(h *head, err error) {
	h.stop()
	if m.err == nil {
		m.err = err
	}
}
