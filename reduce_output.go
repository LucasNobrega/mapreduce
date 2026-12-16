package mapreduce

// reduceOutput writes what Reduce emits for one key. emit cannot return an
// error, so the first write error is kept in err, for the caller to check.
type reduceOutput struct {
	writer OutputWriter
	key    string
	err    error
}

func (o *reduceOutput) emit(value string) {
	if o.err == nil {
		o.err = o.writer.Write(KeyValue{Key: o.key, Value: value})
	}
}
