package mapreduce

import (
	"container/heap"
	"fmt"
	"iter"
)

// sortedMerge merges several streams, each sorted by key, into one stream
// sorted by key (a k-way merge). It holds one record per stream, so its memory
// does not grow with the size of the streams. Records with equal keys come out
// in stream order, so the result does not depend on timing.
type sortedMerge struct {
	heads mergeHeap // the next record of every stream that has one, smallest key on top
	err   error     // the first error a stream returned; the merge ends there
}

// mergeHead is the next record of one stream, and how to pull the one after it.
type mergeHead struct {
	kv     KeyValue
	stream int
	next   func() (KeyValue, error, bool)
	stop   func()
}

func newSortedMerge(streams []iter.Seq2[KeyValue, error]) *sortedMerge {
	m := &sortedMerge{}
	for i, stream := range streams {
		next, stop := iter.Pull2(stream)
		m.advance(&mergeHead{stream: i, next: next, stop: stop})
	}
	return m
}

// nextKey returns the key of the next record, or false once every stream is
// exhausted or one has failed.
func (m *sortedMerge) nextKey() (string, bool) {
	if m.err != nil || len(m.heads) == 0 {
		return "", false
	}
	return m.heads[0].kv.Key, true
}

// valuesOf yields the values of the records with this key at the front of the merge.
func (m *sortedMerge) valuesOf(key string) iter.Seq[string] {
	return keyValues{merge: m, key: key}.all
}

// skipKey drops the remaining records with this key.
func (m *sortedMerge) skipKey(key string) {
	for m.hasKey(key) {
		m.take()
	}
}

// close stops every stream that hasn't finished.
func (m *sortedMerge) close() {
	for _, h := range m.heads {
		h.stop()
	}
	m.heads = nil
}

func (m *sortedMerge) hasKey(key string) bool {
	next, ok := m.nextKey()
	return ok && next == key
}

// take removes the next record and pulls the following one from its stream.
func (m *sortedMerge) take() KeyValue {
	h := heap.Pop(&m.heads).(*mergeHead)
	kv := h.kv
	m.advance(h)
	return kv
}

// advance pulls the next record of h's stream and puts h back on the heap,
// unless the stream has ended or failed.
func (m *sortedMerge) advance(h *mergeHead) {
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

func (m *sortedMerge) fail(h *mergeHead, err error) {
	h.stop()
	if m.err == nil {
		m.err = err
	}
}

// keyValues is the values of one key, read from the front of a merge.
type keyValues struct {
	merge *sortedMerge
	key   string
}

func (v keyValues) all(yield func(string) bool) {
	for v.merge.hasKey(v.key) {
		if !yield(v.merge.take().Value) {
			return
		}
	}
}

// mergeHeap orders stream heads by key, then by stream, for container/heap.
type mergeHeap []*mergeHead

func (h mergeHeap) Len() int { return len(h) }

func (h mergeHeap) Less(i, j int) bool {
	if h[i].kv.Key != h[j].kv.Key {
		return h[i].kv.Key < h[j].kv.Key
	}
	return h[i].stream < h[j].stream
}

func (h mergeHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }

func (h *mergeHeap) Push(x any) { *h = append(*h, x.(*mergeHead)) }

func (h *mergeHeap) Pop() any {
	old := *h
	last := old[len(old)-1]
	*h = old[:len(old)-1]
	return last
}
