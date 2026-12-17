package file

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"iter"
	"math"
	"os"

	"github.com/LucasNobrega/mapreduce"
)

// Shuffle files hold records back to back, each as the key's length (uvarint),
// the key, the value's length (uvarint) and the value. Any bytes survive.

func writeRecord(w *bufio.Writer, kv mapreduce.KeyValue) error {
	if err := writeString(w, kv.Key); err != nil {
		return err
	}
	return writeString(w, kv.Value)
}

func writeString(w *bufio.Writer, s string) error {
	if _, err := w.Write(binary.AppendUvarint(nil, uint64(len(s)))); err != nil {
		return err
	}
	_, err := w.WriteString(s)
	return err
}

// readRecords yields the records of a shuffle file. A file that ends in the
// middle of a record is an error.
func readRecords(path string) iter.Seq2[mapreduce.KeyValue, error] {
	return func(yield func(mapreduce.KeyValue, error) bool) {
		f, err := os.Open(path)
		if err != nil {
			yield(mapreduce.KeyValue{}, err)
			return
		}
		defer closeAfterReading(f)

		for kv, err := range decodeRecords(f) {
			if err != nil {
				yield(mapreduce.KeyValue{}, fmt.Errorf("file shuffle: %s: %w", path, err))
				return
			}
			if !yield(kv, nil) {
				return
			}
		}
	}
}

// decodeRecords yields the records in r, then at most one error: r ending in
// the middle of a record is io.ErrUnexpectedEOF.
func decodeRecords(r io.Reader) iter.Seq2[mapreduce.KeyValue, error] {
	return func(yield func(mapreduce.KeyValue, error) bool) {
		br := bufio.NewReader(r)
		for {
			kv, err := readRecord(br)
			if errors.Is(err, io.EOF) {
				return // r ended between records
			}
			if err != nil {
				yield(mapreduce.KeyValue{}, err)
				return
			}
			if !yield(kv, nil) {
				return
			}
		}
	}
}

// readRecord reads one record. It returns io.EOF only when r ends before the
// record starts; an end inside the record is io.ErrUnexpectedEOF.
func readRecord(r *bufio.Reader) (mapreduce.KeyValue, error) {
	key, err := readString(r)
	if err != nil {
		return mapreduce.KeyValue{}, err
	}
	value, err := readString(r)
	if errors.Is(err, io.EOF) {
		err = io.ErrUnexpectedEOF
	}
	return mapreduce.KeyValue{Key: key, Value: value}, err
}

// exactReadLimit is the longest string read into a buffer of its exact length.
const exactReadLimit = 64 << 10

// readString reads a length and that many bytes. A length is only a claim
// until the bytes arrive: past exactReadLimit the buffer grows with the bytes
// actually read, so a corrupt length costs no more memory than the file holds.
func readString(r *bufio.Reader) (string, error) {
	n, err := binary.ReadUvarint(r)
	if err != nil {
		return "", err
	}
	if n <= exactReadLimit {
		return readExactly(r, int(n))
	}
	buf, err := io.ReadAll(io.LimitReader(r, int64(min(n, math.MaxInt64))))
	if err != nil {
		return "", err
	}
	if uint64(len(buf)) < n {
		return "", io.ErrUnexpectedEOF
	}
	return string(buf), nil
}

func readExactly(r *bufio.Reader, n int) (string, error) {
	buf := make([]byte, n)
	if _, err := io.ReadFull(r, buf); err != nil {
		if errors.Is(err, io.EOF) {
			err = io.ErrUnexpectedEOF
		}
		return "", err
	}
	return string(buf), nil
}

// closeAfterReading closes a file that was only read. Nothing written can be
// lost, so a close error changes nothing.
func closeAfterReading(f *os.File) {
	_ = f.Close()
}

// yieldError yields err once.
func yieldError(err error) iter.Seq2[mapreduce.KeyValue, error] {
	return func(yield func(mapreduce.KeyValue, error) bool) {
		yield(mapreduce.KeyValue{}, err)
	}
}

// yieldNothing yields no records.
func yieldNothing(func(mapreduce.KeyValue, error) bool) {}
