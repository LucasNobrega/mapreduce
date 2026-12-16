package remote

import "fmt"

// Envelope is what travels on the wire: a call's arguments or reply, with the
// job it belongs to. A coordinator turns away calls from another job's workers,
// such as workers left over from before it was restarted on the same address.
//
// It is exported only because net/rpc refuses unexported argument types.
type Envelope[T any] struct {
	JobID string
	Body  T
}

// errOtherJob is the rejection of a call made for another job.
func errOtherJob(got, want string) error {
	if got == "" {
		return fmt.Errorf("remote: a report from a worker that never asked for a task (this coordinator runs job %s)", want)
	}
	return fmt.Errorf("remote: a call for job %s, but this coordinator runs job %s", got, want)
}
