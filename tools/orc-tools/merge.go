package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"

	"github.com/wgzhao/orc-go"
)

func runMerge(args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("merge", flag.ContinueOnError)
	fs.SetOutput(stderr)
	output := fs.String("output", "output.orc", "output ORC file path")
	fs.StringVar(output, "o", "output.orc", "output ORC file path (shorthand)")
	compress := fs.String("compress", "", "compression codec (none, zlib, snappy, lz4, zstd); default inherits from first input")
	stripeSize := fs.Int64("stripe-size", 0, "target stripe size in bytes (0 = library default)")
	fs.Usage = func() {
		fmt.Fprintln(stderr, "Usage: orc-tools merge [options] <file-or-dir>...")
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
		return errors.New("at least one input file or directory is required")
	}

	files, err := collectORCFiles(fs.Args())
	if err != nil {
		return err
	}
	if len(files) == 0 {
		return errors.New("no ORC files found")
	}

	first, err := orc.Open(files[0])
	if err != nil {
		return fmt.Errorf("%s: %w", files[0], err)
	}
	schemaStr := first.Schema().String()
	codec := codecFromKind(first.PostScript().GetCompression())
	_ = first.Close()

	if *compress != "" {
		codec, err = parseCompression(*compress)
		if err != nil {
			return err
		}
	}

	schema, err := orc.ParseSchema(schemaStr)
	if err != nil {
		return fmt.Errorf("failed to parse schema %q: %w", schemaStr, err)
	}

	outFile, err := os.Create(*output)
	if err != nil {
		return err
	}
	opts := []orc.WriterConfigFunc{
		orc.SetSchema(schema),
		orc.SetCompression(codec),
	}
	if *stripeSize > 0 {
		opts = append(opts, orc.SetStripeTargetSize(*stripeSize))
	}
	w, err := orc.NewWriter(outFile, opts...)
	if err != nil {
		_ = outFile.Close()
		return err
	}

	written, err := copyORCFiles(files, schema, w)
	if err != nil {
		_ = w.Close()
		_ = outFile.Close()
		return err
	}
	if err := w.Close(); err != nil {
		_ = outFile.Close()
		return err
	}
	if err := outFile.Close(); err != nil {
		return err
	}
	fmt.Fprintf(stdout, "Merged %d file(s), %d rows into %s\n", len(files), written, *output)
	return nil
}

func copyORCFiles(paths []string, schema *orc.TypeDescription, w *orc.Writer) (int64, error) {
	expectedSchema := schema.String()
	cols := schema.Columns()
	var written int64
	for _, path := range paths {
		r, err := orc.Open(path)
		if err != nil {
			return written, fmt.Errorf("%s: %w", path, err)
		}
		if got := r.Schema().String(); got != expectedSchema {
			_ = r.Close()
			return written, fmt.Errorf("%s: schema mismatch (expected %s, got %s)", path, expectedSchema, got)
		}
		c := r.Select(cols...)
		for c.Stripes() {
			for c.Next() {
				if err := w.Write(c.Row()...); err != nil {
					_ = r.Close()
					return written, err
				}
				written++
			}
		}
		if err := c.Err(); err != nil {
			_ = r.Close()
			return written, fmt.Errorf("%s: %w", path, err)
		}
		_ = r.Close()
	}
	return written, nil
}
