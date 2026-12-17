package fault

import "time"

// Rates are the chances, from 0 to 1, of each fault. Zero means never, and
// the zero value injects nothing.
type Rates struct {
	// Calls to the coordinator.
	DropRequest float64       // the call is lost before the coordinator sees it
	DropReply   float64       // the coordinator handles the call, and its reply is lost
	Delay       float64       // the call first waits a random time below MaxDelay
	MaxDelay    time.Duration //

	// The plug-ins.
	WriteError float64 // a write to the shuffle or the output fails
	ReadError  float64 // a record read from the shuffle is an error instead, which ends the read

	// Kill points: the worker dies there.
	KillOnAssign     float64 // once given a map or reduce task, before running it
	KillMidWrite     float64 // at a write to the shuffle or the output
	KillBeforeReport float64 // after committing a task, instead of reporting it done
}
