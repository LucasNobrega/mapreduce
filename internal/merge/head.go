package merge

import "github.com/LucasNobrega/mapreduce"

// head is the next record of one stream, and how to pull the one after it.
type head struct {
	kv     mapreduce.KeyValue
	stream int
	next   func() (mapreduce.KeyValue, error, bool)
	stop   func()
}
