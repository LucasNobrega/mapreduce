package main

import (
	"context"
	"iter"
	"strconv"
	"strings"
	"unicode"

	"github.com/LucasNobrega/mapreduce"
)

// wordCount counts how often each word appears in the input. A word is a run
// of letters, in any alphabet, lowercased: "The cat, the CAT!" has "the" and
// "cat" twice each, and "don't" is "don" and "t".
var wordCount = mapreduce.Job{Map: countWords, Reduce: sumCounts}

// countWords is the Map: it emits (word, "1") for every word in a line.
func countWords(ctx context.Context, _, line string, emit func(key, value string)) error {
	for _, word := range strings.FieldsFunc(line, isNotLetter) {
		emit(strings.ToLower(word), "1")
	}
	return nil
}

func isNotLetter(r rune) bool {
	return !unicode.IsLetter(r)
}

// sumCounts is the Reduce: it adds up a word's counts.
func sumCounts(ctx context.Context, _ string, counts iter.Seq[string], emit func(value string)) error {
	total := 0
	for count := range counts {
		n, err := strconv.Atoi(count)
		if err != nil {
			return err
		}
		total += n
	}
	emit(strconv.Itoa(total))
	return nil
}
