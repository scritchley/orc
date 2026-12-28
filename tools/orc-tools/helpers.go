package main

import (
	"compress/flate"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/wgzhao/orc-go"
	"github.com/wgzhao/orc-go/proto"
)

func parseCompression(name string) (orc.CompressionCodec, error) {
	switch strings.ToLower(strings.TrimSpace(name)) {
	case "none":
		return orc.CompressionNone{}, nil
	case "zlib":
		return orc.CompressionZlib{Level: flate.DefaultCompression}, nil
	case "snappy":
		return orc.CompressionSnappy{}, nil
	case "lz4":
		return orc.CompressionLz4{}, nil
	case "zstd":
		return orc.CompressionZstd{}, nil
	default:
		return nil, fmt.Errorf("unsupported compression %q (supported: none, zlib, snappy, lz4, zstd)", name)
	}
}

func codecFromKind(kind proto.CompressionKind) orc.CompressionCodec {
	switch kind {
	case proto.CompressionKind_ZLIB:
		return orc.CompressionZlib{Level: flate.DefaultCompression}
	case proto.CompressionKind_SNAPPY:
		return orc.CompressionSnappy{}
	case proto.CompressionKind_LZ4:
		return orc.CompressionLz4{}
	case proto.CompressionKind_ZSTD:
		return orc.CompressionZstd{}
	default:
		return orc.CompressionNone{}
	}
}

// collectORCFiles resolves file and directory paths into a sorted list of ORC file paths.
// Hidden files and directories (starting with '.' or '_') are skipped inside directories,
// matching Apache Hive/Spark and Java orc-tools conventions.
func collectORCFiles(paths []string) ([]string, error) {
	var files []string
	for _, p := range paths {
		info, err := os.Stat(p)
		if err != nil {
			return nil, err
		}
		if !info.IsDir() {
			files = append(files, p)
			continue
		}
		err = filepath.WalkDir(p, func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			base := d.Name()
			if path != p && (strings.HasPrefix(base, ".") || strings.HasPrefix(base, "_")) {
				if d.IsDir() {
					return filepath.SkipDir
				}
				return nil
			}
			if !d.IsDir() && strings.HasSuffix(strings.ToLower(base), ".orc") {
				files = append(files, path)
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	sort.Strings(files)
	return files, nil
}

func valueToJSON(v any) any {
	switch x := v.(type) {
	case nil:
		return nil
	case orc.Float:
		f := float64(x)
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return fmt.Sprint(f)
		}
		return f
	case orc.Double:
		f := float64(x)
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return fmt.Sprint(f)
		}
		return f
	case float32:
		f := float64(x)
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return fmt.Sprint(f)
		}
		return f
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return fmt.Sprint(x)
		}
		return x
	case orc.Decimal:
		return x.String()
	case orc.Date:
		return x.UTC().Format("2006-01-02")
	case time.Time:
		return x.UTC().Format(time.RFC3339Nano)
	case []byte:
		return base64.StdEncoding.EncodeToString(x)
	case orc.Struct:
		m := make(map[string]any, len(x))
		for k, val := range x {
			m[k] = valueToJSON(val)
		}
		return m
	case map[string]any:
		m := make(map[string]any, len(x))
		for k, val := range x {
			m[k] = valueToJSON(val)
		}
		return m
	case []orc.MapEntry:
		m := make(map[string]any, len(x))
		for _, entry := range x {
			m[fmt.Sprint(entry.Key)] = valueToJSON(entry.Value)
		}
		return m
	case []any:
		out := make([]any, len(x))
		for i, item := range x {
			out[i] = valueToJSON(item)
		}
		return out
	default:
		return x
	}
}

func valueToCSVString(v any) string {
	switch x := v.(type) {
	case nil:
		return ""
	case orc.Decimal:
		return x.String()
	case orc.Date:
		return x.UTC().Format("2006-01-02")
	case time.Time:
		return x.UTC().Format(time.RFC3339Nano)
	case []byte:
		return base64.StdEncoding.EncodeToString(x)
	case orc.Struct, map[string]any, []orc.MapEntry, []any:
		b, err := json.Marshal(valueToJSON(x))
		if err != nil {
			return fmt.Sprint(x)
		}
		return string(b)
	default:
		return fmt.Sprint(x)
	}
}

func formatFileVersion(v []uint32) string {
	if len(v) == 0 {
		return "unknown"
	}
	parts := make([]string, len(v))
	for i, n := range v {
		parts[i] = fmt.Sprintf("%d", n)
	}
	return strings.Join(parts, ".")
}

func formatWriterName(id uint32) string {
	switch id {
	case 0:
		return "ORC_JAVA"
	case 1:
		return "ORC_CPP"
	case 2:
		return "PRESTO"
	case 3:
		return "SCRITCHLEY_GO"
	case 4:
		return "TRINO"
	case 5:
		return "CUDF"
	default:
		return fmt.Sprintf("UNKNOWN(%d)", id)
	}
}

func formatColumnStats(cs *proto.ColumnStatistics) string {
	if cs == nil {
		return "none"
	}
	parts := []string{fmt.Sprintf("count: %d", cs.GetNumberOfValues())}
	if cs.HasNull != nil {
		parts = append(parts, fmt.Sprintf("hasNull: %v", cs.GetHasNull()))
	}
	if s := cs.GetIntStatistics(); s != nil {
		if s.Minimum != nil {
			parts = append(parts, fmt.Sprintf("min: %d", s.GetMinimum()))
		}
		if s.Maximum != nil {
			parts = append(parts, fmt.Sprintf("max: %d", s.GetMaximum()))
		}
		if s.Sum != nil {
			parts = append(parts, fmt.Sprintf("sum: %d", s.GetSum()))
		}
	}
	if s := cs.GetDoubleStatistics(); s != nil {
		if s.Minimum != nil {
			parts = append(parts, fmt.Sprintf("min: %g", s.GetMinimum()))
		}
		if s.Maximum != nil {
			parts = append(parts, fmt.Sprintf("max: %g", s.GetMaximum()))
		}
		if s.Sum != nil {
			parts = append(parts, fmt.Sprintf("sum: %g", s.GetSum()))
		}
	}
	if s := cs.GetStringStatistics(); s != nil {
		if s.Minimum != nil {
			parts = append(parts, fmt.Sprintf("min: %s", s.GetMinimum()))
		}
		if s.Maximum != nil {
			parts = append(parts, fmt.Sprintf("max: %s", s.GetMaximum()))
		}
		if s.Sum != nil {
			parts = append(parts, fmt.Sprintf("sum: %d", s.GetSum()))
		}
	}
	if s := cs.GetBucketStatistics(); s != nil && len(s.GetCount()) > 0 {
		parts = append(parts, fmt.Sprintf("true: %d", s.GetCount()[0]))
	}
	if s := cs.GetDecimalStatistics(); s != nil {
		if s.Minimum != nil {
			parts = append(parts, fmt.Sprintf("min: %s", s.GetMinimum()))
		}
		if s.Maximum != nil {
			parts = append(parts, fmt.Sprintf("max: %s", s.GetMaximum()))
		}
		if s.Sum != nil {
			parts = append(parts, fmt.Sprintf("sum: %s", s.GetSum()))
		}
	}
	if s := cs.GetDateStatistics(); s != nil {
		if s.Minimum != nil {
			d := time.Unix(int64(s.GetMinimum())*86400, 0).UTC().Format("2006-01-02")
			parts = append(parts, fmt.Sprintf("min: %s", d))
		}
		if s.Maximum != nil {
			d := time.Unix(int64(s.GetMaximum())*86400, 0).UTC().Format("2006-01-02")
			parts = append(parts, fmt.Sprintf("max: %s", d))
		}
	}
	if s := cs.GetTimestampStatistics(); s != nil {
		if s.MinimumUtc != nil {
			parts = append(parts, fmt.Sprintf("min: %s", time.UnixMilli(s.GetMinimumUtc()).UTC().Format(time.RFC3339Nano)))
		} else if s.Minimum != nil {
			parts = append(parts, fmt.Sprintf("min: %s", time.UnixMilli(s.GetMinimum()).UTC().Format(time.RFC3339Nano)))
		}
		if s.MaximumUtc != nil {
			parts = append(parts, fmt.Sprintf("max: %s", time.UnixMilli(s.GetMaximumUtc()).UTC().Format(time.RFC3339Nano)))
		} else if s.Maximum != nil {
			parts = append(parts, fmt.Sprintf("max: %s", time.UnixMilli(s.GetMaximum()).UTC().Format(time.RFC3339Nano)))
		}
	}
	if s := cs.GetBinaryStatistics(); s != nil && s.Sum != nil {
		parts = append(parts, fmt.Sprintf("sum: %d", s.GetSum()))
	}
	return strings.Join(parts, " ")
}

func splitColumns(raw string) []string {
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if s := strings.TrimSpace(p); s != "" {
			out = append(out, s)
		}
	}
	return out
}

func formatBytes(n int64) string {
	const (
		kb = 1024
		mb = 1024 * kb
		gb = 1024 * mb
	)
	switch {
	case n >= gb:
		return fmt.Sprintf("%.2f GiB", float64(n)/float64(gb))
	case n >= mb:
		return fmt.Sprintf("%.2f MiB", float64(n)/float64(mb))
	case n >= kb:
		return fmt.Sprintf("%.2f KiB", float64(n)/float64(kb))
	default:
		return fmt.Sprintf("%d B", n)
	}
}
