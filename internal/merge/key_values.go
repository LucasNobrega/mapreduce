package merge

// keyValues is the values of one key, read from the front of a merge.
type keyValues struct {
	merge *Merge
	key   string
}

func (v keyValues) all(yield func(string) bool) {
	for v.merge.hasKey(v.key) {
		if !yield(v.merge.take().Value) {
			return
		}
	}
}
