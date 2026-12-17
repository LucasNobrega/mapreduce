package file

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"runtime"
	"testing"

	"github.com/LucasNobrega/mapreduce"
)

// A corrupt length must not be believed: the file holds only a few bytes, so
// reading it must not ask for gigabytes.
func TestDecodingAHugeLengthAllocatesOnlyWhatTheFileHolds(t *testing.T) {
	for _, length := range []uint64{1 << 34, 1 << 62, 1<<64 - 1} {
		data := append(binary.AppendUvarint(nil, length), "only a few bytes"...)

		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		records, err := decodeAll(data)
		runtime.ReadMemStats(&after)

		if !errors.Is(err, io.ErrUnexpectedEOF) || len(records) != 0 {
			t.Fatalf("length %d: got %v and %d records, want io.ErrUnexpectedEOF and none", length, err, len(records))
		}
		if allocated := after.TotalAlloc - before.TotalAlloc; allocated > 1<<20 {
			t.Fatalf("length %d: allocated %d bytes for a %d-byte file", length, allocated, len(data))
		}
	}
}

func TestDecodingReadsLongRecordsWhole(t *testing.T) {
	long := mapreduce.KeyValue{Key: string(bytes.Repeat([]byte("k"), 200_000)), Value: string(bytes.Repeat([]byte("v"), 1<<20))}

	records, err := decodeAll(encode(long, long))

	if err != nil || len(records) != 2 || records[0] != long || records[1] != long {
		t.Fatalf("got %d records and %v, want the two long records back", len(records), err)
	}
}

// FuzzDecodeRecords feeds the decoder any bytes: it must yield records and then
// at most one error, and never panic.
func FuzzDecodeRecords(f *testing.F) {
	twoRecords := encode(mapreduce.KeyValue{Key: "apple", Value: "1"}, mapreduce.KeyValue{Key: "", Value: "pear\x00"})
	for cut := range len(twoRecords) + 1 {
		f.Add(twoRecords[:cut]) // a file cut short at every byte
	}
	f.Add(binary.AppendUvarint(nil, 1<<62))
	f.Add([]byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01}) // a uvarint too long for 64 bits

	f.Fuzz(fuzzDecodeRecords)
}

func fuzzDecodeRecords(t *testing.T, data []byte) {
	errs, bytesOut := 0, 0
	for kv, err := range decodeRecords(bytes.NewReader(data)) {
		if errs > 0 {
			t.Fatalf("yielded (%q, %v) after an error", kv, err)
		}
		if err != nil {
			errs++
			continue
		}
		bytesOut += len(kv.Key) + len(kv.Value)
	}
	if bytesOut > len(data) {
		t.Fatalf("decoded %d bytes of records from %d bytes", bytesOut, len(data))
	}
}

// FuzzRecordRoundTrip writes any two records and reads them back.
func FuzzRecordRoundTrip(f *testing.F) {
	f.Add("apple", "1")
	f.Add("", "")
	f.Add("\x00\xff", "a\nb\tc")
	f.Fuzz(fuzzRecordRoundTrip)
}

func fuzzRecordRoundTrip(t *testing.T, key, value string) {
	want := []mapreduce.KeyValue{{Key: key, Value: value}, {Key: value, Value: key}}

	got, err := decodeAll(encode(want...))

	if err != nil || len(got) != 2 || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("wrote %q, read %q (error %v)", want, got, err)
	}
}

func encode(records ...mapreduce.KeyValue) []byte {
	var b bytes.Buffer
	w := bufio.NewWriter(&b)
	for _, kv := range records {
		if err := writeRecord(w, kv); err != nil {
			panic(err) // a bytes.Buffer doesn't fail
		}
	}
	if err := w.Flush(); err != nil {
		panic(err)
	}
	return b.Bytes()
}

// decodeAll decodes data, stopping at the first error.
func decodeAll(data []byte) ([]mapreduce.KeyValue, error) {
	var records []mapreduce.KeyValue
	for kv, err := range decodeRecords(bytes.NewReader(data)) {
		if err != nil {
			return records, err
		}
		records = append(records, kv)
	}
	return records, nil
}
