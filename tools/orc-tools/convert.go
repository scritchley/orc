package main

import (
	"bufio"
	"encoding/base64"
	"encoding/csv"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math/big"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/wgzhao/orc-go"
)

func runConvert(args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("convert", flag.ContinueOnError)
	fs.SetOutput(stderr)
	output := fs.String("output", "output.orc", "output ORC file path")
	fs.StringVar(output, "o", "output.orc", "output ORC file path (shorthand)")
	schemaStr := fs.String("schema", "", "ORC schema string (auto-discovered for JSON/ORC if omitted)")
	fs.StringVar(schemaStr, "s", "", "ORC schema string (shorthand)")
	compress := fs.String("compress", "zlib", "compression codec: none, zlib, snappy, lz4, zstd")
	sep := fs.String("separator", ",", "CSV field separator character")
	fs.StringVar(sep, "S", ",", "CSV field separator character (shorthand)")
	header := fs.Bool("header", false, "treat first row of each CSV file as a header")
	tsLayout := fs.String("timestampformat", "", "Go time layout for parsing timestamps")
	fs.StringVar(tsLayout, "t", "", "Go time layout for parsing timestamps (shorthand)")
	inputFormat := fs.String("format", "auto", "input format: auto, csv, json, orc")
	stripeSize := fs.Int64("stripe-size", 0, "target stripe size in bytes (0 = library default)")
	fs.Usage = func() {
		fmt.Fprintln(stderr, "Usage: orc-tools convert [options] <file>...")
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
		return errors.New("at least one input file is required")
	}
	codec, err := parseCompression(*compress)
	if err != nil {
		return err
	}
	comma, size := utf8.DecodeRuneInString(*sep)
	if comma == utf8.RuneError || size != len(*sep) {
		return fmt.Errorf("separator must be a single character, got %q", *sep)
	}

	inputs := fs.Args()
	fmtKind := strings.ToLower(*inputFormat)
	if fmtKind == "auto" {
		ext := strings.ToLower(filepath.Ext(inputs[0]))
		switch ext {
		case ".csv", ".tsv":
			fmtKind = "csv"
		case ".json", ".jsonl", ".ndjson":
			fmtKind = "json"
		case ".orc":
			fmtKind = "orc"
		default:
			return fmt.Errorf("cannot detect input format from %q; pass --format csv|json|orc", inputs[0])
		}
	}

	var schema *orc.TypeDescription
	if *schemaStr != "" {
		schema, err = orc.ParseSchema(*schemaStr)
		if err != nil {
			return fmt.Errorf("invalid schema: %w", err)
		}
	} else {
		switch fmtKind {
		case "json":
			var inferred *inferredType
			for _, p := range inputs {
				f, err := os.Open(p)
				if err != nil {
					return err
				}
				t, err := inferSchemaFromReaders([]io.Reader{f})
				_ = f.Close()
				if err != nil {
					return fmt.Errorf("%s: %w", p, err)
				}
				inferred = mergeInferred(inferred, t)
			}
			schema, err = orc.ParseSchema(inferred.orcString())
			if err != nil {
				return fmt.Errorf("failed to parse inferred schema %q: %w", inferred.orcString(), err)
			}
		case "orc":
			r, err := orc.Open(inputs[0])
			if err != nil {
				return err
			}
			schema, err = orc.ParseSchema(r.Schema().String())
			_ = r.Close()
			if err != nil {
				return err
			}
		case "csv":
			schema, err = inferCSVSchema(inputs[0], comma, *header)
			if err != nil {
				return err
			}
		default:
			return fmt.Errorf("unsupported input format %q", fmtKind)
		}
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

	var written int64
	switch fmtKind {
	case "json":
		written, err = convertJSONFiles(inputs, schema, w, *tsLayout)
	case "csv":
		written, err = convertCSVFiles(inputs, schema, w, comma, *header, *tsLayout)
	case "orc":
		written, err = copyORCFiles(inputs, schema, w)
	}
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
	fmt.Fprintf(stdout, "Wrote %d rows to %s (%s)\n", written, *output, schema.String())
	return nil
}

func inferCSVSchema(path string, comma rune, hasHeader bool) (*orc.TypeDescription, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	r := csv.NewReader(f)
	r.Comma = comma
	rec, err := r.Read()
	if err != nil {
		return nil, fmt.Errorf("%s: failed to read CSV header/sample: %w", path, err)
	}
	parts := make([]string, len(rec))
	for i, col := range rec {
		name := fmt.Sprintf("_col%d", i)
		if hasHeader {
			sanitized := strings.TrimSpace(col)
			if sanitized != "" {
				name = sanitized
			}
		}
		parts[i] = name + ":string"
	}
	return orc.ParseSchema("struct<" + strings.Join(parts, ",") + ">")
}

func convertJSONFiles(paths []string, schema *orc.TypeDescription, w *orc.Writer, tsLayout string) (int64, error) {
	cols := schema.Columns()
	var written int64
	for _, path := range paths {
		f, err := os.Open(path)
		if err != nil {
			return written, err
		}
		dec := json.NewDecoder(bufio.NewReader(f))
		dec.UseNumber()
		for {
			var doc map[string]any
			if err := dec.Decode(&doc); err != nil {
				if errors.Is(err, io.EOF) {
					break
				}
				_ = f.Close()
				return written, fmt.Errorf("%s row %d: %w", path, written+1, err)
			}
			row := make([]any, len(cols))
			for i, col := range cols {
				colSchema, err := schema.GetField(col)
				if err != nil {
					_ = f.Close()
					return written, err
				}
				val, err := coerceValue(doc[col], colSchema, tsLayout)
				if err != nil {
					_ = f.Close()
					return written, fmt.Errorf("%s row %d col %q: %w", path, written+1, col, err)
				}
				row[i] = val
			}
			if err := w.Write(row...); err != nil {
				_ = f.Close()
				return written, err
			}
			written++
		}
		_ = f.Close()
	}
	return written, nil
}

func convertCSVFiles(paths []string, schema *orc.TypeDescription, w *orc.Writer, comma rune, hasHeader bool, tsLayout string) (int64, error) {
	cols := schema.Columns()
	var written int64
	for _, path := range paths {
		f, err := os.Open(path)
		if err != nil {
			return written, err
		}
		r := csv.NewReader(f)
		r.Comma = comma
		line := 0
		for {
			rec, err := r.Read()
			if err != nil {
				if errors.Is(err, io.EOF) {
					break
				}
				_ = f.Close()
				return written, fmt.Errorf("%s line %d: %w", path, line+1, err)
			}
			line++
			if line == 1 && hasHeader {
				continue
			}
			row := make([]any, len(cols))
			for i, col := range cols {
				if i >= len(rec) || rec[i] == "" {
					row[i] = nil
					continue
				}
				colSchema, err := schema.GetField(col)
				if err != nil {
					_ = f.Close()
					return written, err
				}
				val, err := coerceValue(rec[i], colSchema, tsLayout)
				if err != nil {
					_ = f.Close()
					return written, fmt.Errorf("%s line %d col %q: %w", path, line, col, err)
				}
				row[i] = val
			}
			if err := w.Write(row...); err != nil {
				_ = f.Close()
				return written, err
			}
			written++
		}
		_ = f.Close()
	}
	return written, nil
}

func coerceValue(v any, td *orc.TypeDescription, tsLayout string) (any, error) {
	if v == nil {
		return nil, nil
	}
	typeStr := td.String()
	switch {
	case typeStr == "boolean":
		switch x := v.(type) {
		case bool:
			return x, nil
		case string:
			return strconv.ParseBool(strings.TrimSpace(x))
		default:
			return nil, fmt.Errorf("cannot convert %T to boolean", v)
		}
	case typeStr == "tinyint":
		n, err := toInt64(v)
		if err != nil {
			return nil, err
		}
		return int8(n), nil
	case typeStr == "smallint", typeStr == "int", typeStr == "bigint":
		return toInt64(v)
	case typeStr == "float":
		f, err := toFloat64(v)
		if err != nil {
			return nil, err
		}
		return float32(f), nil
	case typeStr == "double":
		return toFloat64(v)
	case typeStr == "string", strings.HasPrefix(typeStr, "varchar"), strings.HasPrefix(typeStr, "char"):
		switch x := v.(type) {
		case string:
			return x, nil
		case json.Number:
			return x.String(), nil
		default:
			return fmt.Sprint(x), nil
		}
	case typeStr == "binary":
		s, ok := v.(string)
		if !ok {
			return nil, fmt.Errorf("cannot convert %T to binary", v)
		}
		b, err := base64.StdEncoding.DecodeString(s)
		if err != nil {
			return []byte(s), nil
		}
		return b, nil
	case typeStr == "date":
		s := fmt.Sprint(v)
		t, err := time.Parse("2006-01-02", strings.TrimSpace(s))
		if err != nil {
			return nil, err
		}
		return orc.Date{Time: t.UTC()}, nil
	case typeStr == "timestamp":
		s := strings.TrimSpace(fmt.Sprint(v))
		if tsLayout != "" {
			return time.Parse(tsLayout, s)
		}
		for _, layout := range []string{time.RFC3339Nano, "2006-01-02 15:04:05.999999999", "2006-01-02 15:04:05", "2006-01-02T15:04:05", "2006-01-02"} {
			if t, err := time.Parse(layout, s); err == nil {
				return t.UTC(), nil
			}
		}
		return nil, fmt.Errorf("cannot parse timestamp %q", s)
	case strings.HasPrefix(typeStr, "decimal("):
		scale := int64(0)
		if idx := strings.IndexByte(typeStr, ','); idx >= 0 {
			end := strings.IndexByte(typeStr, ')')
			if end > idx {
				scale, _ = strconv.ParseInt(typeStr[idx+1:end], 10, 64)
			}
		}
		s := strings.TrimSpace(fmt.Sprint(v))
		r, ok := new(big.Rat).SetString(s)
		if !ok {
			return nil, fmt.Errorf("cannot parse decimal %q", s)
		}
		denom := new(big.Int).Exp(big.NewInt(10), big.NewInt(scale), nil)
		scaled := new(big.Rat).Mul(r, new(big.Rat).SetInt(denom))
		mant := new(big.Int).Quo(scaled.Num(), scaled.Denom())
		return orc.NewDecimal(mant, scale), nil
	case strings.HasPrefix(typeStr, "array<"):
		arr, ok := v.([]any)
		if !ok {
			if s, ok := v.(string); ok {
				if err := json.Unmarshal([]byte(s), &arr); err != nil {
					return nil, err
				}
			} else {
				return nil, fmt.Errorf("cannot convert %T to array", v)
			}
		}
		return arr, nil
	case strings.HasPrefix(typeStr, "struct<"):
		m, ok := v.(map[string]any)
		if !ok {
			if s, ok := v.(string); ok {
				if err := json.Unmarshal([]byte(s), &m); err != nil {
					return nil, err
				}
			} else {
				return nil, fmt.Errorf("cannot convert %T to struct", v)
			}
		}
		st := make(orc.Struct, len(m))
		for k, val := range m {
			st[k] = val
		}
		return st, nil
	case strings.HasPrefix(typeStr, "map<"):
		m, ok := v.(map[string]any)
		if !ok {
			if s, ok := v.(string); ok {
				if err := json.Unmarshal([]byte(s), &m); err != nil {
					return nil, err
				}
			} else {
				return nil, fmt.Errorf("cannot convert %T to map", v)
			}
		}
		keys := make([]string, 0, len(m))
		for k := range m {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		entries := make([]orc.MapEntry, len(keys))
		for i, k := range keys {
			entries[i] = orc.MapEntry{Key: k, Value: m[k]}
		}
		return entries, nil
	default:
		return v, nil
	}
}

func toInt64(v any) (int64, error) {
	switch x := v.(type) {
	case int64:
		return x, nil
	case json.Number:
		return x.Int64()
	case float64:
		return int64(x), nil
	case string:
		return strconv.ParseInt(strings.TrimSpace(x), 10, 64)
	default:
		return 0, fmt.Errorf("cannot convert %T to integer", v)
	}
}

func toFloat64(v any) (float64, error) {
	switch x := v.(type) {
	case float64:
		return x, nil
	case json.Number:
		return x.Float64()
	case int64:
		return float64(x), nil
	case string:
		return strconv.ParseFloat(strings.TrimSpace(x), 64)
	default:
		return 0, fmt.Errorf("cannot convert %T to float", v)
	}
}
