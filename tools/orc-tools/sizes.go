package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"sort"

	"github.com/wgzhao/orc-go"
	"github.com/wgzhao/orc-go/proto"
)

type columnSize struct {
	ID         int     `json:"id"`
	Name       string  `json:"name"`
	Type       string  `json:"type"`
	Bytes      uint64  `json:"bytes"`
	Percentage float64 `json:"percentage"`
}

func runSizes(args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("sizes", flag.ContinueOnError)
	fs.SetOutput(stderr)
	asJSON := fs.Bool("json", false, "output column sizes as JSON")
	fs.Usage = func() {
		fmt.Fprintln(stderr, "Usage: orc-tools sizes [options] <file-or-dir>...")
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
	if len(files) == 0 {
		return errors.New("no ORC files found")
	}

	colBytes := make(map[int]uint64)
	colNames := make(map[int]string)
	colTypes := make(map[int]string)
	var totalBytes uint64
	var totalRows int64

	for _, path := range files {
		r, err := orc.Open(path)
		if err != nil {
			return fmt.Errorf("%s: %w", path, err)
		}
		totalRows += int64(r.NumRows())
		footer := r.Footer()
		types := footer.GetTypes()
		buildColumnLabels(types, 0, "", colNames, colTypes)

		numStripes := len(footer.GetStripes())
		for i := 0; i < numStripes; i++ {
			sf, err := r.StripeFooter(i)
			if err != nil {
				_ = r.Close()
				return fmt.Errorf("%s stripe %d: %w", path, i, err)
			}
			for _, stream := range sf.GetStreams() {
				colID := int(stream.GetColumn())
				length := stream.GetLength()
				colBytes[colID] += length
				totalBytes += length
			}
		}
		_ = r.Close()
	}

	ids := make([]int, 0, len(colNames))
	for id := range colNames {
		ids = append(ids, id)
	}
	sort.Ints(ids)

	sizes := make([]columnSize, 0, len(ids))
	for _, id := range ids {
		b := colBytes[id]
		if b == 0 && id == 0 {
			continue
		}
		pct := 0.0
		if totalBytes > 0 {
			pct = float64(b) * 100.0 / float64(totalBytes)
		}
		sizes = append(sizes, columnSize{
			ID:         id,
			Name:       colNames[id],
			Type:       colTypes[id],
			Bytes:      b,
			Percentage: pct,
		})
	}
	sort.Slice(sizes, func(i, j int) bool {
		if sizes[i].Bytes != sizes[j].Bytes {
			return sizes[i].Bytes > sizes[j].Bytes
		}
		return sizes[i].ID < sizes[j].ID
	})

	if *asJSON {
		out := struct {
			Files      int          `json:"files"`
			TotalRows  int64        `json:"totalRows"`
			TotalBytes uint64       `json:"totalBytes"`
			Columns    []columnSize `json:"columns"`
		}{
			Files:      len(files),
			TotalRows:  totalRows,
			TotalBytes: totalBytes,
			Columns:    sizes,
		}
		enc := json.NewEncoder(stdout)
		enc.SetIndent("", "  ")
		return enc.Encode(out)
	}

	fmt.Fprintf(stdout, "Percent  Bytes        Name\n")
	for _, s := range sizes {
		fmt.Fprintf(stdout, "%6.2f%%  %-12d %s (%s)\n", s.Percentage, s.Bytes, s.Name, s.Type)
	}
	fmt.Fprintf(stdout, "\nTotal files: %d, Total rows: %d, Total stream bytes: %d (%s)\n",
		len(files), totalRows, totalBytes, formatBytes(int64(totalBytes)))
	return nil
}

func buildColumnLabels(types []*proto.Type, idx int, prefix string, names, kindMap map[int]string) {
	if idx < 0 || idx >= len(types) {
		return
	}
	t := types[idx]
	if prefix == "" {
		names[idx] = "<root>"
	} else {
		names[idx] = prefix
	}
	kindMap[idx] = t.GetKind().String()

	subTypes := t.GetSubtypes()
	fieldNames := t.GetFieldNames()
	switch t.GetKind() {
	case proto.Type_STRUCT:
		for i, sub := range subTypes {
			field := fmt.Sprintf("_col%d", i)
			if i < len(fieldNames) && fieldNames[i] != "" {
				field = fieldNames[i]
			}
			childPrefix := field
			if prefix != "" {
				childPrefix = prefix + "." + field
			}
			buildColumnLabels(types, int(sub), childPrefix, names, kindMap)
		}
	case proto.Type_LIST:
		if len(subTypes) > 0 {
			childPrefix := "_elem"
			if prefix != "" {
				childPrefix = prefix + "[]"
			}
			buildColumnLabels(types, int(subTypes[0]), childPrefix, names, kindMap)
		}
	case proto.Type_MAP:
		if len(subTypes) >= 2 {
			kp, vp := "key", "value"
			if prefix != "" {
				kp = prefix + ".key"
				vp = prefix + ".value"
			}
			buildColumnLabels(types, int(subTypes[0]), kp, names, kindMap)
			buildColumnLabels(types, int(subTypes[1]), vp, names, kindMap)
		}
	case proto.Type_UNION:
		for i, sub := range subTypes {
			childPrefix := fmt.Sprintf("tag%d", i)
			if prefix != "" {
				childPrefix = fmt.Sprintf("%s.tag%d", prefix, i)
			}
			buildColumnLabels(types, int(sub), childPrefix, names, kindMap)
		}
	}
}
