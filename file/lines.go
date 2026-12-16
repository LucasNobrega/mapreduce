package file

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"iter"
	"os"
	"strings"

	"github.com/LucasNobrega/mapreduce"
)

// readLines yields the lines of a text file keyed by "<path>:<byte offset>".
// Lines can be any length, and the last one needs no newline.
func readLines(path string) iter.Seq2[mapreduce.KeyValue, error] {
	return func(yield func(mapreduce.KeyValue, error) bool) {
		f, err := os.Open(path)
		if err != nil {
			yield(mapreduce.KeyValue{}, err)
			return
		}
		defer closeAfterReading(f)

		r := bufio.NewReader(f)
		offset := 0
		for {
			line, err := r.ReadString('\n')
			if line != "" {
				kv := mapreduce.KeyValue{Key: fmt.Sprintf("%s:%d", path, offset), Value: trimLineEnd(line)}
				if !yield(kv, nil) {
					return
				}
				offset += len(line)
			}
			if errors.Is(err, io.EOF) {
				return
			}
			if err != nil {
				yield(mapreduce.KeyValue{}, err)
				return
			}
		}
	}
}

// trimLineEnd removes a trailing "\n" or "\r\n".
func trimLineEnd(line string) string {
	line = strings.TrimSuffix(line, "\n")
	return strings.TrimSuffix(line, "\r")
}
