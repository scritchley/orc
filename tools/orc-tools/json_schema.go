package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"sort"
	"strings"
)

type inferredKind int

const (
	kindNull inferredKind = iota
	kindBoolean
	kindBigInt
	kindDouble
	kindString
	kindArray
	kindStruct
)

type inferredType struct {
	kind   inferredKind
	elem   *inferredType
	fields map[string]*inferredType
}

func inferValue(v any) *inferredType {
	switch x := v.(type) {
	case nil:
		return &inferredType{kind: kindNull}
	case bool:
		return &inferredType{kind: kindBoolean}
	case json.Number:
		s := x.String()
		if !strings.ContainsAny(s, ".eE") {
			if _, err := x.Int64(); err == nil {
				return &inferredType{kind: kindBigInt}
			}
		}
		return &inferredType{kind: kindDouble}
	case float64:
		if x == float64(int64(x)) {
			return &inferredType{kind: kindBigInt}
		}
		return &inferredType{kind: kindDouble}
	case string:
		return &inferredType{kind: kindString}
	case []any:
		var elem *inferredType
		for _, item := range x {
			elem = mergeInferred(elem, inferValue(item))
		}
		if elem == nil {
			elem = &inferredType{kind: kindNull}
		}
		return &inferredType{kind: kindArray, elem: elem}
	case map[string]any:
		fields := make(map[string]*inferredType, len(x))
		for k, val := range x {
			fields[k] = inferValue(val)
		}
		return &inferredType{kind: kindStruct, fields: fields}
	default:
		return &inferredType{kind: kindString}
	}
}

func mergeInferred(a, b *inferredType) *inferredType {
	if a == nil || a.kind == kindNull {
		return b
	}
	if b == nil || b.kind == kindNull {
		return a
	}
	if a.kind == b.kind {
		switch a.kind {
		case kindArray:
			return &inferredType{kind: kindArray, elem: mergeInferred(a.elem, b.elem)}
		case kindStruct:
			fields := make(map[string]*inferredType, len(a.fields)+len(b.fields))
			for k, v := range a.fields {
				fields[k] = v
			}
			for k, v := range b.fields {
				fields[k] = mergeInferred(fields[k], v)
			}
			return &inferredType{kind: kindStruct, fields: fields}
		default:
			return a
		}
	}
	// Promote numeric types cleanly.
	if (a.kind == kindBigInt && b.kind == kindDouble) || (a.kind == kindDouble && b.kind == kindBigInt) {
		return &inferredType{kind: kindDouble}
	}
	return &inferredType{kind: kindString}
}

func (t *inferredType) orcString() string {
	if t == nil {
		return "string"
	}
	switch t.kind {
	case kindBoolean:
		return "boolean"
	case kindBigInt:
		return "bigint"
	case kindDouble:
		return "double"
	case kindString, kindNull:
		return "string"
	case kindArray:
		return "array<" + t.elem.orcString() + ">"
	case kindStruct:
		keys := make([]string, 0, len(t.fields))
		for k := range t.fields {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		parts := make([]string, 0, len(keys))
		for _, k := range keys {
			parts = append(parts, k+":"+t.fields[k].orcString())
		}
		return "struct<" + strings.Join(parts, ",") + ">"
	default:
		return "string"
	}
}

func (t *inferredType) prettyString(indent int) string {
	if t == nil {
		return "string"
	}
	pad := strings.Repeat("  ", indent)
	switch t.kind {
	case kindArray:
		return "array<\n" + pad + "  " + t.elem.prettyString(indent+1) + "\n" + pad + ">"
	case kindStruct:
		keys := make([]string, 0, len(t.fields))
		for k := range t.fields {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		var b strings.Builder
		b.WriteString("struct<\n")
		for i, k := range keys {
			b.WriteString(pad)
			b.WriteString("  ")
			b.WriteString(k)
			b.WriteString(":")
			b.WriteString(t.fields[k].prettyString(indent + 1))
			if i < len(keys)-1 {
				b.WriteString(",")
			}
			b.WriteString("\n")
		}
		b.WriteString(pad)
		b.WriteString(">")
		return b.String()
	default:
		return t.orcString()
	}
}

func (t *inferredType) printFlat(prefix string, out io.Writer) {
	if t == nil {
		fmt.Fprintf(out, "%s: string\n", prefix)
		return
	}
	switch t.kind {
	case kindStruct:
		keys := make([]string, 0, len(t.fields))
		for k := range t.fields {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			name := k
			if prefix != "" {
				name = prefix + "." + k
			}
			t.fields[k].printFlat(name, out)
		}
	case kindArray:
		fmt.Fprintf(out, "%s: %s\n", prefix, t.orcString())
	default:
		fmt.Fprintf(out, "%s: %s\n", prefix, t.orcString())
	}
}

func (t *inferredType) tableDDL(name string) string {
	if t == nil || t.kind != kindStruct {
		return fmt.Sprintf("CREATE TABLE %s (\n  value %s\n)\nSTORED AS ORC;", name, t.orcString())
	}
	keys := make([]string, 0, len(t.fields))
	for k := range t.fields {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	fmt.Fprintf(&b, "CREATE TABLE %s (\n", name)
	for i, k := range keys {
		fmt.Fprintf(&b, "  %s %s", k, t.fields[k].orcString())
		if i < len(keys)-1 {
			b.WriteString(",")
		}
		b.WriteString("\n")
	}
	b.WriteString(")\nSTORED AS ORC;")
	return b.String()
}

func inferSchemaFromReaders(readers []io.Reader) (*inferredType, error) {
	var root *inferredType
	for _, r := range readers {
		dec := json.NewDecoder(bufio.NewReader(r))
		dec.UseNumber()
		for {
			var doc any
			if err := dec.Decode(&doc); err != nil {
				if errors.Is(err, io.EOF) {
					break
				}
				return nil, err
			}
			root = mergeInferred(root, inferValue(doc))
		}
	}
	if root == nil {
		return nil, errors.New("no JSON documents found")
	}
	return root, nil
}

func runJSONSchema(args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("json-schema", flag.ContinueOnError)
	fs.SetOutput(stderr)
	pretty := fs.Bool("pretty", false, "pretty print the schema")
	fs.BoolVar(pretty, "p", false, "pretty print the schema (shorthand)")
	flat := fs.Bool("flat", false, "print the schema as a flat list of field types")
	fs.BoolVar(flat, "f", false, "print the schema as a flat list (shorthand)")
	table := fs.Bool("table", false, "print the schema as a Hive CREATE TABLE statement")
	fs.BoolVar(table, "t", false, "print the schema as a Hive table declaration (shorthand)")
	tableName := fs.String("table-name", "my_table", "table name to use with -t/--table")
	fs.Usage = func() {
		fmt.Fprintln(stderr, "Usage: orc-tools json-schema [options] <file>...")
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
		return errors.New("at least one JSON file path is required")
	}

	var root *inferredType
	for _, path := range fs.Args() {
		f, err := os.Open(path)
		if err != nil {
			return err
		}
		t, err := inferSchemaFromReaders([]io.Reader{f})
		_ = f.Close()
		if err != nil {
			return fmt.Errorf("%s: %w", path, err)
		}
		root = mergeInferred(root, t)
	}
	if root == nil {
		return errors.New("no JSON documents found")
	}

	switch {
	case *table:
		fmt.Fprintln(stdout, root.tableDDL(*tableName))
	case *flat:
		root.printFlat("", stdout)
	case *pretty:
		fmt.Fprintln(stdout, root.prettyString(0))
	default:
		fmt.Fprintln(stdout, root.orcString())
	}
	return nil
}
