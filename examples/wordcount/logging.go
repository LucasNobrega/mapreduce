package main

import (
	"flag"
	"log/slog"
	"os"
)

func addVerboseFlag(flags *flag.FlagSet) *bool {
	return flags.Bool("v", false, "log every task, not only the job's progress and problems")
}

// newLogger logs text lines to stderr: the job's progress and problems, and
// with verbose every task as well.
func newLogger(verbose bool) *slog.Logger {
	level := slog.LevelInfo
	if verbose {
		level = slog.LevelDebug
	}
	return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level}))
}
