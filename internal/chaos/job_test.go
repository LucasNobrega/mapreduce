package chaos_test

import (
	"context"
	"iter"
	"slices"
	"strings"

	"github.com/LucasNobrega/mapreduce"
)

// index lists, for every word, the records it appears in. Reduce keeps the
// values in the order it gets them, so a change in that order, and not only
// a lost or doubled value, changes the output.
var index = mapreduce.Job{Map: wordRecords, Reduce: joinInOrder}

func wordRecords(ctx context.Context, key, line string, emit func(key, value string)) error {
	for word := range strings.FieldsSeq(line) {
		emit(word, key)
	}
	return nil
}

func joinInOrder(ctx context.Context, word string, records iter.Seq[string], emit func(value string)) error {
	emit(strings.Join(slices.Collect(records), " "))
	return nil
}
