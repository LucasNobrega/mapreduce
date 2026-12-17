package main

import (
	"errors"
	"flag"
	"os"

	"github.com/LucasNobrega/mapreduce/file"
)

// dirs are the directories both subcommands are given.
type dirs struct {
	shuffle string
	out     string
}

func addDirFlags(flags *flag.FlagSet) *dirs {
	d := &dirs{}
	flags.StringVar(&d.shuffle, "shuffle", "", "shared directory for intermediate data (removed after the job)")
	flags.StringVar(&d.out, "out", "", "shared directory for the results")
	return d
}

func (d *dirs) check(inputs []string) error {
	switch {
	case d.shuffle == "" || d.out == "":
		return errors.New("-shuffle and -out are required")
	case len(inputs) == 0:
		return errors.New("no input files")
	}
	return nil
}

// cleanUp removes what the job leaves behind: the shuffle directory, and the
// temporary files of reduce attempts that never finished.
func (d *dirs) cleanUp() error {
	output, err := file.NewOutput(d.out)
	if err != nil {
		return err
	}
	return errors.Join(os.RemoveAll(d.shuffle), output.RemoveTemp())
}
