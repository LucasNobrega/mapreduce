package mapreduce_test

import (
	"context"
	"fmt"
	"iter"
	"log"
	"slices"
	"strings"

	"github.com/LucasNobrega/mapreduce"
	"github.com/LucasNobrega/mapreduce/local"
	"github.com/LucasNobrega/mapreduce/memory"
)

// backlinks finds, for every page, the pages that link to it.
var backlinks = mapreduce.Job{Map: linkSources, Reduce: listSources}

// linkSources is the Map: a record is a page and the pages it links to, and
// each link becomes (target, source).
func linkSources(ctx context.Context, page, links string, emit func(key, value string)) error {
	for target := range strings.FieldsSeq(links) {
		emit(target, page)
	}
	return nil
}

// listSources is the Reduce: it lists the pages that link to target, each once,
// in order.
func listSources(ctx context.Context, target string, sources iter.Seq[string], emit func(value string)) error {
	pages := slices.Compact(slices.Sorted(sources))
	emit(strings.Join(pages, ","))
	return nil
}

// A job runs in one process with local.Run and the memory plug-ins. Each
// slice given to memory.NewInput becomes one map task.
func Example() {
	input := memory.NewInput(
		[]mapreduce.KeyValue{
			{Key: "home.html", Value: "about.html blog.html"},
			{Key: "about.html", Value: "home.html"},
		},
		[]mapreduce.KeyValue{
			{Key: "blog.html", Value: "home.html about.html"},
			{Key: "post.html", Value: "home.html home.html blog.html"},
		},
	)
	output := memory.NewOutput()

	err := local.Run(context.Background(), backlinks, local.Config{Input: input, Output: output, Reduces: 2})
	if err != nil {
		log.Fatal(err)
	}

	for reduceTask := range 2 {
		results, _ := output.Result(reduceTask)
		for _, kv := range results {
			fmt.Printf("%s <- %s\n", kv.Key, kv.Value)
		}
	}
	// Output:
	// blog.html <- home.html,post.html
	// about.html <- blog.html,home.html
	// home.html <- about.html,blog.html,post.html
}
