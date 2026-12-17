// Package plugtest checks implementations of the mapreduce plug-in interfaces
// against their contracts. A new Shuffle or Output passes the same suite as the
// built-in ones: call TestInput, TestShuffle or TestOutput from one of its tests.
package plugtest
