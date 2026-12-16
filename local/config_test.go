package local_test

import (
	"time"

	"github.com/LucasNobrega/mapreduce"
	"github.com/LucasNobrega/mapreduce/local"
)

// Each with* returns a copy of cfg with one field changed.

func withInput(cfg local.Config, in mapreduce.Input) local.Config {
	cfg.Input = in
	return cfg
}

func withOutput(cfg local.Config, out mapreduce.Output) local.Config {
	cfg.Output = out
	return cfg
}

func withReduces(cfg local.Config, n int) local.Config {
	cfg.Reduces = n
	return cfg
}

func withWorkers(cfg local.Config, n int) local.Config {
	cfg.Workers = n
	return cfg
}

func withTimeout(cfg local.Config, d time.Duration) local.Config {
	cfg.TaskTimeout = d
	return cfg
}
