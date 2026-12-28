package orc

import (
	"bufio"
	"compress/gzip"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"os"
	"path"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"
	_ "time/tzdata"
)

func TestReadExamples(t *testing.T) {

	testCases := []struct {
		expected string
		example  string
	}{
		{
			expected: "decimal.jsn.gz",
			example:  "decimal.orc",
		},
		{
			expected: "TestOrcFile.test1.jsn.gz",
			example:  "TestOrcFile.test1.orc",
		},
		{
			expected: "orc_split_elim.jsn.gz",
			example:  "orc_split_elim.orc",
		},
		{
			expected: "orc-file-11-format.jsn.gz",
			example:  "orc-file-11-format.orc",
		},
		{
			expected: "TestOrcFile.emptyFile.jsn.gz",
			example:  "TestOrcFile.emptyFile.orc",
		},
		{
			expected: "nulls-at-end-snappy.jsn.gz",
			example:  "nulls-at-end-snappy.orc",
		},
		{
			expected: "TestOrcFile.testUnionAndTimestamp.jsn.gz",
			example:  "TestOrcFile.testUnionAndTimestamp.orc",
		},
		{
			expected: "TestOrcFile.testSnappy.jsn.gz",
			example:  "TestOrcFile.testSnappy.orc",
		},
		{
			expected: "TestVectorOrcFile.testLz4.jsn.gz",
			example:  "TestVectorOrcFile.testLz4.orc",
		},
		{
			expected: "TestOrcFile.testDate2038.jsn.gz",
			example:  "TestOrcFile.testDate2038.orc",
		},
		{
			expected: "TestOrcFile.testDate1900.jsn.gz",
			example:  "TestOrcFile.testDate1900.orc",
		},
		{
			expected: "TestOrcFile.columnProjection.jsn.gz",
			example:  "TestOrcFile.columnProjection.orc",
		},
		{
			expected: "over1k_bloom.jsn.gz",
			example:  "over1k_bloom.orc",
		},
		{
			expected: "TestOrcFile.metaData.jsn.gz",
			example:  "TestOrcFile.metaData.orc",
		},
		{
			expected: "TestOrcFile.testMemoryManagementV11.jsn.gz",
			example:  "TestOrcFile.testMemoryManagementV11.orc",
		},
		{
			expected: "TestOrcFile.testMemoryManagementV12.jsn.gz",
			example:  "TestOrcFile.testMemoryManagementV12.orc",
		},
		{
			expected: "TestOrcFile.testPredicatePushdown.jsn.gz",
			example:  "TestOrcFile.testPredicatePushdown.orc",
		},
		{
			expected: "TestOrcFile.testSeek.jsn.gz",
			example:  "TestOrcFile.testSeek.orc",
		},
		{
			expected: "TestOrcFile.testStringAndBinaryStatistics.jsn.gz",
			example:  "TestOrcFile.testStringAndBinaryStatistics.orc",
		},
		{
			expected: "TestOrcFile.testStripeLevelStats.jsn.gz",
			example:  "TestOrcFile.testStripeLevelStats.orc",
		},
		{
			expected: "TestOrcFile.testWithoutIndex.jsn.gz",
			example:  "TestOrcFile.testWithoutIndex.orc",
		},
	}

	for _, tc := range testCases {

		t.Run(fmt.Sprintf("comparing %s to %s", tc.expected, tc.example), func(t *testing.T) {

			expectedFile, err := os.Open(path.Join("./examples/expected", tc.expected))
			if err != nil {
				t.Fatal(err)
			}
			defer expectedFile.Close()
			expectedGz, err := gzip.NewReader(expectedFile)
			if err != nil {
				t.Fatal(err)
			}
			defer expectedGz.Close()
			expected := json.NewDecoder(expectedGz)

			r, err := Open(path.Join("./examples/", tc.example))
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close()

			// Log out the schema description, helps in the event of a test failure.
			t.Log(r.Schema().String())

			c := r.Select("*")

			var rowNum int
			for c.Stripes() {
				for c.Next() {
					var want map[string]interface{}
					if err := expected.Decode(&want); err != nil {
						if err == io.EOF {
							t.Fatalf("row %d: file has more rows than expected", rowNum)
						}
						t.Fatalf("row %d: decode expected row: %v", rowNum, err)
					}
					actual, ok := normalizeExampleValue(c.Row()[0]).(map[string]interface{})
					if !ok {
						t.Fatalf("row %d: expected struct row, got %T", rowNum, c.Row()[0])
					}
					if err := compareExampleValues(want, actual, fmt.Sprintf("row %d", rowNum)); err != nil {
						t.Fatal(err)
					}
					rowNum++
				}
			}
			if err := c.Err(); err != nil {
				t.Fatal(err)
			}
			var extra map[string]interface{}
			if err := expected.Decode(&extra); err != io.EOF {
				if err == nil {
					t.Fatalf("expected file has more than %d rows", rowNum)
				}
				t.Fatal(err)
			}

		})

	}

}

func TestReadTimestampScalarExample(t *testing.T) {
	f, err := os.Open(path.Join("./examples/expected", "TestOrcFile.testTimestamp.jsn.gz"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	gz, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	defer gz.Close()

	dec := json.NewDecoder(gz)
	var expected []string
	for dec.More() {
		var ts string
		if err := dec.Decode(&ts); err != nil {
			t.Fatal(err)
		}
		expected = append(expected, ts)
	}

	r, err := Open("./examples/TestOrcFile.testTimestamp.orc")
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()

	c := r.Select("*")
	var rowNum int
	for c.Stripes() {
		for c.Next() {
			if rowNum >= len(expected) {
				t.Fatalf("row %d: file has more rows than expected", rowNum)
			}
			ts, ok := c.Row()[0].(time.Time)
			if !ok {
				t.Fatalf("row %d: expected timestamp, got %T", rowNum, c.Row()[0])
			}
			if got := formatExampleTimestamp(ts); got != expected[rowNum] {
				t.Fatalf("row %d: expected %q, got %q", rowNum, expected[rowNum], got)
			}
			rowNum++
		}
	}
	if err := c.Err(); err != nil {
		t.Fatal(err)
	}
	if rowNum != len(expected) {
		t.Fatalf("read %d rows, expected %d", rowNum, len(expected))
	}
}

func TestReadDemo12Example(t *testing.T) {
	f, err := os.Open(path.Join("./examples/expected", "demo-12-zlib.jsn.gz"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	gz, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	defer gz.Close()
	scanner := bufio.NewScanner(gz)
	scanner.Buffer(make([]byte, 64*1024), 1024*1024)

	r, err := Open("./examples/demo-12-zlib.orc")
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()

	c := r.Select("*")
	var rowNum int
	for c.Stripes() {
		for c.Next() {
			if !scanner.Scan() {
				t.Fatalf("row %d: file has more rows than expected (scan err: %v)", rowNum, scanner.Err())
			}
			// The fixture has ~1.9M rows; compare a deterministic sample while
			// still decoding every row and checking the expected row count.
			if rowNum < 100 || rowNum%1000 == 0 {
				var want map[string]interface{}
				if err := json.Unmarshal(scanner.Bytes(), &want); err != nil {
					t.Fatalf("row %d: decode expected row: %v", rowNum, err)
				}
				actual, ok := normalizeExampleValue(c.Row()[0]).(map[string]interface{})
				if !ok {
					t.Fatalf("row %d: expected struct row, got %T", rowNum, c.Row()[0])
				}
				if err := compareExampleValues(want, actual, fmt.Sprintf("row %d", rowNum)); err != nil {
					t.Fatal(err)
				}
			}
			rowNum++
		}
	}
	if err := c.Err(); err != nil {
		t.Fatal(err)
	}
	if scanner.Scan() {
		t.Fatalf("expected file has more than %d rows", rowNum)
	}
	if err := scanner.Err(); err != nil {
		t.Fatal(err)
	}
	if got, want := uint64(rowNum), uint64(r.NumRows()); got != want {
		t.Fatalf("read %d rows, footer reports %d", got, want)
	}
}

func TestLzoExampleUnsupported(t *testing.T) {
	if _, err := Open("examples/TestVectorOrcFile.testLzo.orc"); err == nil {
		t.Fatal("expected error for LZO-compressed example")
	} else if !strings.Contains(err.Error(), "unsupported compression kind LZO") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestVersion1999Example(t *testing.T) {
	r, err := Open("examples/version1999.orc")
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if got := r.Schema().String(); got != "struct<>" {
		t.Fatalf("schema = %q, want struct<>", got)
	}
	if got := r.NumRows(); got != 0 {
		t.Fatalf("rows = %d, want 0", got)
	}
	stripes, err := r.NumStripes()
	if err != nil {
		t.Fatal(err)
	}
	if stripes != 0 {
		t.Fatalf("stripes = %d, want 0", stripes)
	}
}

func formatExampleTimestamp(t time.Time) string {
	t = t.UTC()
	base := t.Format("2006-01-02 15:04:05")
	nanos := t.Nanosecond()
	if nanos == 0 {
		return base + ".0"
	}
	frac := strings.TrimRight(fmt.Sprintf("%09d", nanos), "0")
	return base + "." + frac
}

func normalizeExampleValue(value interface{}) interface{} {
	switch v := value.(type) {
	case nil, bool, string, float64:
		return v
	case float32:
		// Expected files format float32 values with 7 significant digits.
		f, err := strconv.ParseFloat(strconv.FormatFloat(float64(v), 'g', 7, 32), 64)
		if err != nil {
			return v
		}
		return f
	case Float:
		// Expected files format float32 values with 7 significant digits.
		f, err := strconv.ParseFloat(strconv.FormatFloat(float64(v), 'g', 7, 32), 64)
		if err != nil {
			return v
		}
		return f
	case Double:
		// Expected files format float64 values with 14 significant digits.
		f, err := strconv.ParseFloat(strconv.FormatFloat(float64(v), 'g', 14, 64), 64)
		if err != nil {
			return v
		}
		return f
	case int8:
		return float64(v)
	case int16:
		return float64(v)
	case int32:
		return float64(v)
	case int64:
		return float64(v)
	case int:
		return float64(v)
	case uint8:
		return float64(v)
	case uint16:
		return float64(v)
	case uint32:
		return float64(v)
	case uint64:
		return float64(v)
	case uint:
		return float64(v)
	case Decimal:
		f, err := strconv.ParseFloat(v.String(), 64)
		if err != nil {
			return v.String()
		}
		return f
	case Date:
		return v.UTC().Format("2006-01-02")
	case time.Time:
		return formatExampleTimestamp(v)
	case []byte:
		out := make([]interface{}, len(v))
		for i, b := range v {
			out[i] = float64(b)
		}
		return out
	case Struct:
		out := make(map[string]interface{}, len(v))
		for k, val := range v {
			out[k] = normalizeExampleValue(val)
		}
		return out
	case map[string]interface{}:
		out := make(map[string]interface{}, len(v))
		for k, val := range v {
			out[k] = normalizeExampleValue(val)
		}
		return out
	case []MapEntry:
		out := make([]interface{}, len(v))
		for i, entry := range v {
			out[i] = map[string]interface{}{
				"key":   normalizeExampleValue(entry.Key),
				"value": normalizeExampleValue(entry.Value),
			}
		}
		return out
	case UnionValue:
		return map[string]interface{}{
			"tag":   float64(v.Tag),
			"value": normalizeExampleValue(v.Value),
		}
	case []interface{}:
		out := make([]interface{}, len(v))
		for i, val := range v {
			out[i] = normalizeExampleValue(val)
		}
		return out
	default:
		return v
	}
}

func compareExampleValues(want, got interface{}, path string) error {
	switch w := want.(type) {
	case float64:
		g, ok := got.(float64)
		if !ok {
			return fmt.Errorf("%s: expected %v (%T), got %v (%T)", path, want, want, got, got)
		}
		if w == g || (math.IsNaN(w) && math.IsNaN(g)) {
			return nil
		}
		scale := math.Max(math.Abs(w), math.Abs(g))
		if math.Abs(w-g) <= 1e-12*scale {
			return nil
		}
		return fmt.Errorf("%s: expected %v (%T), got %v (%T)", path, want, want, got, got)
	case []interface{}:
		g, ok := got.([]interface{})
		if !ok {
			return fmt.Errorf("%s: expected list (%T), got %v (%T)", path, want, got, got)
		}
		if len(w) != len(g) {
			return fmt.Errorf("%s: expected %d elements, got %d", path, len(w), len(g))
		}
		for i := range w {
			if err := compareExampleValues(w[i], g[i], fmt.Sprintf("%s[%d]", path, i)); err != nil {
				return err
			}
		}
		return nil
	case map[string]interface{}:
		g, ok := got.(map[string]interface{})
		if !ok {
			return fmt.Errorf("%s: expected object (%T), got %v (%T)", path, want, got, got)
		}
		if len(w) != len(g) {
			return fmt.Errorf("%s: expected %d columns, got %d", path, len(w), len(g))
		}
		for k, wv := range w {
			gv, ok := g[k]
			if !ok {
				return fmt.Errorf("%s: column %q expected but not present", path, k)
			}
			if err := compareExampleValues(wv, gv, fmt.Sprintf("%s.%s", path, k)); err != nil {
				return err
			}
		}
		return nil
	default:
		if !reflect.DeepEqual(want, got) {
			return fmt.Errorf("%s: expected %v (%T), got %v (%T)", path, want, want, got, got)
		}
		return nil
	}
}
