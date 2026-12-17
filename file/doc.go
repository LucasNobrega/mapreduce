// Package file provides mapreduce.Input, mapreduce.Shuffle and mapreduce.Output
// on files. Put the shuffle's and the output's directories on a filesystem every
// worker can reach (local disk for one machine, NFS or EFS for several), and the
// same job runs across processes and machines.
//
// The Input reads text files a line at a time. The Shuffle keeps each map
// attempt's output in a directory of its own, one file per partition, and
// publishes it with one atomic rename. The Output writes one "key<TAB>value"
// file per reduce task.
//
// Nothing is synced to disk explicitly: on NFS, closing a file sends it to the
// server, and on one machine's local disk a crash of the machine also ends the
// coordinator, so the job is lost either way.
package file
