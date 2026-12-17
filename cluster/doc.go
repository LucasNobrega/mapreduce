// Package cluster runs a MapReduce job across processes and machines: one
// coordinator, and workers that connect to it over TCP. Every worker runs the
// same job (the same Map and Reduce) with plug-ins that all of them can reach,
// such as the file package's on a shared filesystem.
//
// A worker learns the coordinator's job ID from its first reply and sends it
// with every call after that, so a coordinator turns away workers of another
// job, such as workers left over from a coordinator that ran before it on the
// same address.
//
// Whoever creates the shuffle and output directories removes what the job
// leaves in them once RunCoordinator returns: the whole shuffle directory, and
// the output's temporary files (file.Output.RemoveTemp).
package cluster
