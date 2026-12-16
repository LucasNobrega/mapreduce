package worker

import (
	"context"
	"errors"
	"time"

	"github.com/LucasNobrega/mapreduce/internal/coordinator"
)

// scriptedCoordinator hands out a fixed list of assignments, then whenEmpty
// (exit, unless set), and records every report.
type scriptedCoordinator struct {
	script      []coordinator.Assignment
	whenEmpty   coordinator.Assignment
	requestErr  error // returned instead of an coordinator.Assignment once the script runs out
	reportErr   error // returned from every report
	requestedAt []time.Time
	completions []coordinator.Completion
	failures    []coordinator.Failure
}

func scripted(script ...coordinator.Assignment) *scriptedCoordinator {
	return &scriptedCoordinator{script: script, whenEmpty: coordinator.Assignment{Kind: coordinator.ExitTask}}
}

// maxRequests stops a worker that loops without waiting, so such a bug fails
// the test instead of growing requestedAt until the machine runs out of memory.
const maxRequests = 1000

func (s *scriptedCoordinator) RequestTask(ctx context.Context) (coordinator.Assignment, error) {
	if len(s.requestedAt) >= maxRequests {
		return coordinator.Assignment{}, errors.New("scripted coordinator: too many requests, is the worker waiting?")
	}
	s.requestedAt = append(s.requestedAt, time.Now())
	if len(s.script) > 0 {
		next := s.script[0]
		s.script = s.script[1:]
		return next, nil
	}
	if s.requestErr != nil {
		return coordinator.Assignment{}, s.requestErr
	}
	return s.whenEmpty, nil
}

func (s *scriptedCoordinator) ReportCompletion(ctx context.Context, done coordinator.Completion) error {
	s.completions = append(s.completions, done)
	return s.reportErr
}

func (s *scriptedCoordinator) ReportFailure(ctx context.Context, f coordinator.Failure) error {
	s.failures = append(s.failures, f)
	return s.reportErr
}
