// Package memory provides in-memory implementations of mapreduce.Input,
// mapreduce.Shuffle and mapreduce.Output. Everything lives in the process, so
// they suit tests and jobs that run in a single process.
package memory
