package chaos_test

import (
	"fmt"
	"time"
)

// runStats is what happened during a run, logged for interest.
type runStats struct {
	deaths         int64         // workers killed or given up, and replaced
	completedTwice int           // tasks that two attempts or more finished
	fakeTime       time.Duration // how long the job took on the fake clock
}

func (s runStats) String() string {
	return fmt.Sprintf("%d workers died, %d tasks completed twice, %v of fake time", s.deaths, s.completedTwice, s.fakeTime)
}
