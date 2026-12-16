package mapreduce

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
