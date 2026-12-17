package main

import (
	"context"
	"maps"
	"slices"
	"testing"
)

func TestMapCountsRunsOfLettersLowercased(t *testing.T) {
	cases := []struct {
		line string
		want map[string]int
	}{
		{"", map[string]int{}},
		{"The cat, the CAT!", map[string]int{"the": 2, "cat": 2}},
		{"don't", map[string]int{"don": 1, "t": 1}},
		{"café au lait", map[string]int{"café": 1, "au": 1, "lait": 1}},
		{"r2d2 and 42", map[string]int{"r": 1, "d": 1, "and": 1}},
		{"  tabs\tand\r\nnewlines  ", map[string]int{"tabs": 1, "and": 1, "newlines": 1}},
		{"Ünïcödé ÜNÏCÖDÉ", map[string]int{"ünïcödé": 2}},
	}
	for _, tc := range cases {
		got := make(map[string]int)
		if err := countWords(context.Background(), "in.txt:0", tc.line, countInto(got)); err != nil {
			t.Fatal(err)
		}
		if !maps.Equal(got, tc.want) {
			t.Errorf("words in %q:\n got  %v\n want %v", tc.line, got, tc.want)
		}
	}
}

func TestReduceEmitsHowManyValuesAKeyHas(t *testing.T) {
	var emitted []string
	err := sumCounts(context.Background(), "cat", slices.Values([]string{"1", "1", "1"}), appendTo(&emitted))

	if err != nil || !slices.Equal(emitted, []string{"3"}) {
		t.Fatalf("Reduce emitted %q, %v; want [\"3\"], nil", emitted, err)
	}
}

// countInto returns an emit that adds up what Map emits for each word.
func countInto(counts map[string]int) func(key, value string) {
	return func(word, one string) {
		if one != "1" {
			panic("Map emitted " + one + ", want 1")
		}
		counts[word]++
	}
}

func appendTo(values *[]string) func(string) {
	return func(v string) { *values = append(*values, v) }
}
