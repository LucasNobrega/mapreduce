package mapreduce

// mergeHead is the next record of one stream, and how to pull the one after it.
type mergeHead struct {
	kv     KeyValue
	stream int
	next   func() (KeyValue, error, bool)
	stop   func()
}
