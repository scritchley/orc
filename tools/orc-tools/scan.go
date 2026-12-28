package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"time"

	"github.com/wgzhao/orc-go"
)

func runScan(args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("scan", flag.ContinueOnError)
	fs.SetOutput(stderr)
	showSchema := fs.Bool("schema", false, "print the schema of each file")
	fs.BoolVar(showSchema, "s", false, "print the schema of each file (shorthand)")
	verbose := fs.Bool("verbose", false, "print per-file errors and continue scanning")
	fs.BoolVar(verbose, "v", false, "print per-file errors and continue (shorthand)")
	cols := fs.String("columns", "", "comma-separated list of columns to scan")
	fs.StringVar(cols, "c", "", "comma-separated list of columns to scan (shorthand)")
	fs.Usage = func() {
		fmt.Fprintln(stderr, "Usage: orc-tools scan [options] <file-or-dir>...")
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

	var failed int
	for _, path := range files {
		start := time.Now()
		rows, stripes, schema, err := scanFile(path, *cols)
		if err != nil {
			if *verbose {
				fmt.Fprintf(stderr, "FAILED %s: %v\n", path, err)
				failed++
				continue
			}
			return fmt.Errorf("%s: %w", path, err)
		}
		if *showSchema {
			fmt.Fprintf(stdout, "File: %s\nSchema: %s\n", path, schema)
		}
		fmt.Fprintf(stdout, "Rows: %d, Stripes: %d, Time: %s (%s)\n", rows, stripes, time.Since(start).Round(time.Millisecond), path)
	}
	if failed > 0 {
		return fmt.Errorf("%d file(s) failed to scan", failed)
	}
	return nil
}

func scanFile(path, colsFlag string) (rows int64, stripes int, schema string, err error) {
	r, err := orc.Open(path)
	if err != nil {
		return 0, 0, "", err
	}
	defer r.Close()

	schema = r.Schema().String()
	selected := r.Schema().Columns()
	if colsFlag != "" {
		selected = splitColumns(colsFlag)
	}
	c := r.Select(selected...)
	for c.Stripes() {
		stripes++
		for c.Next() {
			rows++
		}
	}
	if err := c.Err(); err != nil {
		return rows, stripes, schema, err
	}
	return rows, stripes, schema, nil
}
