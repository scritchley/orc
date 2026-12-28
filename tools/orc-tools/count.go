package main

import (
	"errors"
	"flag"
	"fmt"
	"io"

	"github.com/wgzhao/orc-go"
)

func runCount(args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("count", flag.ContinueOnError)
	fs.SetOutput(stderr)
	verbose := fs.Bool("verbose", false, "print row count for each file")
	fs.BoolVar(verbose, "v", false, "print row count for each file (shorthand)")
	fs.Usage = func() {
		fmt.Fprintln(stderr, "Usage: orc-tools count [options] <file-or-dir>...")
		fs.PrintDefaults()
	}
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() == 0 {
		fs.Usage()
		return errors.New("at least one file or directory path is required")
	}

	files, err := collectORCFiles(fs.Args())
	if err != nil {
		return err
	}
	var total int64
	for _, path := range files {
		r, err := orc.Open(path)
		if err != nil {
			return fmt.Errorf("%s: %w", path, err)
		}
		rows := int64(r.NumRows())
		_ = r.Close()
		total += rows
		if *verbose {
			fmt.Fprintf(stdout, "%s: %d\n", path, rows)
		}
	}
	fmt.Fprintln(stdout, total)
	return nil
}
