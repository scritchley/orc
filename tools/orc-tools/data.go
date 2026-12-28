package main

import (
	"encoding/csv"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"unicode/utf8"

	"github.com/wgzhao/orc-go"
)

func runData(args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("data", flag.ContinueOnError)
	fs.SetOutput(stderr)
	lines := fs.Int64("lines", 0, "maximum number of rows to print (0 = all)")
	fs.Int64Var(lines, "n", 0, "maximum number of rows to print (shorthand)")
	cols := fs.String("columns", "", "comma-separated list of columns to print")
	fs.StringVar(cols, "c", "", "comma-separated list of columns to print (shorthand)")
	format := fs.String("format", "json", "output format: json (default) or csv")
	fs.StringVar(format, "f", "json", "output format (shorthand)")
	header := fs.Bool("header", false, "print column names header row when format is csv")
	sep := fs.String("separator", ",", "field separator character when format is csv")
	fs.StringVar(sep, "S", ",", "field separator character (shorthand)")
	fs.Usage = func() {
		fmt.Fprintln(stderr, "Usage: orc-tools data [options] <file>...")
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
		return errors.New("at least one ORC file path is required")
	}
	if *format != "json" && *format != "csv" {
		return fmt.Errorf("unsupported format %q (supported: json, csv)", *format)
	}
	comma, size := utf8.DecodeRuneInString(*sep)
	if comma == utf8.RuneError || size != len(*sep) {
		return fmt.Errorf("separator must be a single character, got %q", *sep)
	}

	files, err := collectORCFiles(fs.Args())
	if err != nil {
		return err
	}

	var csvWriter *csv.Writer
	if *format == "csv" {
		csvWriter = csv.NewWriter(stdout)
		csvWriter.Comma = comma
	}
	jsonEnc := json.NewEncoder(stdout)
	jsonEnc.SetEscapeHTML(false)

	var printed int64
	headerWritten := false
	for _, path := range files {
		if *lines > 0 && printed >= *lines {
			break
		}
		r, err := orc.Open(path)
		if err != nil {
			return fmt.Errorf("%s: %w", path, err)
		}
		selected := r.Schema().Columns()
		if *cols != "" {
			selected = splitColumns(*cols)
		}
		if *format == "csv" && *header && !headerWritten {
			if err := csvWriter.Write(selected); err != nil {
				_ = r.Close()
				return err
			}
			headerWritten = true
		}

		c := r.Select(selected...)
		strRow := make([]string, len(selected))
		for c.Stripes() {
			for c.Next() {
				if *lines > 0 && printed >= *lines {
					break
				}
				row := c.Row()
				if *format == "csv" {
					for i, v := range row {
						strRow[i] = valueToCSVString(v)
					}
					if err := csvWriter.Write(strRow); err != nil {
						_ = r.Close()
						return err
					}
				} else {
					obj := make(map[string]any, len(selected))
					for i, col := range selected {
						obj[col] = valueToJSON(row[i])
					}
					if err := jsonEnc.Encode(obj); err != nil {
						_ = r.Close()
						return err
					}
				}
				printed++
			}
		}
		if err := c.Err(); err != nil {
			_ = r.Close()
			return fmt.Errorf("%s: %w", path, err)
		}
		_ = r.Close()
	}

	if csvWriter != nil {
		csvWriter.Flush()
		if err := csvWriter.Error(); err != nil {
			return err
		}
	}
	return nil
}
