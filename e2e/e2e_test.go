//go:build e2e

package e2e

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math/big"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/wgzhao/orc-go"
)

const e2eSchemaString = "struct<" +
	"id:int," +
	"dt:date," +
	"ts:timestamp," +
	"d0:decimal(5,0)," +
	"d2:decimal(18,2)," +
	"d38:decimal(38,10)," +
	"flag:boolean," +
	"label:string," +
	"status:string," +
	"nested:struct<ndt:date,nts:timestamp,nd:decimal(12,3)>>"

const rowCount = 1200

type columnSpec struct {
	Name      string       `json:"name"`
	Type      string       `json:"type"`
	Precision int          `json:"precision"`
	Scale     int          `json:"scale"`
	Fields    []columnSpec `json:"fields,omitempty"`
}

type schemaSpec struct {
	Columns []columnSpec `json:"columns"`
}

var testSpec = schemaSpec{
	Columns: []columnSpec{
		{Name: "id", Type: "int"},
		{Name: "dt", Type: "date"},
		{Name: "ts", Type: "timestamp"},
		{Name: "d0", Type: "decimal", Precision: 5, Scale: 0},
		{Name: "d2", Type: "decimal", Precision: 18, Scale: 2},
		{Name: "d38", Type: "decimal", Precision: 38, Scale: 10},
		{Name: "flag", Type: "boolean"},
		{Name: "label", Type: "string"},
		{Name: "status", Type: "string"},
		{Name: "nested", Type: "struct", Fields: []columnSpec{
			{Name: "ndt", Type: "date"},
			{Name: "nts", Type: "timestamp"},
			{Name: "nd", Type: "decimal", Precision: 12, Scale: 3},
		}},
	},
}

type nestedValue struct {
	ndt *int32   // days since epoch
	nts *int64   // unix nanoseconds
	nd  *big.Int // unscaled, scale 3
}

type e2eRow struct {
	id     int64
	dt     *int32
	ts     *int64
	d0     *big.Int
	d2     *big.Int
	d38    *big.Int
	flag   *bool
	label  *string
	status *string
	nested *nestedValue
}

type e2eCheck struct {
	Codec     string `json:"codec"`
	Direction string `json:"direction"`
	File      string `json:"file"`
	SHA256    string `json:"sha256"`
	Rows      int    `json:"rows"`
	Stripes   int    `json:"stripes"`
	Status    string `json:"status"`
	Error     string `json:"error,omitempty"`
}

type e2eReport struct {
	Schema         string     `json:"schema"`
	ExpectedRows   int        `json:"expected_rows"`
	ExpectedSHA256 string     `json:"expected_sha256"`
	GoVersion      string     `json:"go_version"`
	PyArrowVersion string     `json:"pyarrow_version"`
	PythonVersion  string     `json:"python_version"`
	Checks         []e2eCheck `json:"checks"`
}

func i32(v int32) *int32    { return &v }
func i64(v int64) *int64    { return &v }
func boolp(v bool) *bool    { return &v }
func strp(v string) *string { return &v }

func mustBig(v string) *big.Int {
	n, ok := new(big.Int).SetString(v, 10)
	if !ok {
		panic("invalid big.Int: " + v)
	}
	return n
}

func bigInt64(v int64) *big.Int { return big.NewInt(v) }

func dayNumber(t time.Time) int32 {
	return int32(t.UTC().Unix() / 86400)
}

func unixNanos(t time.Time) int64 {
	return t.Unix()*1_000_000_000 + int64(t.Nanosecond())
}

func buildDataset() []e2eRow {
	rows := []e2eRow{
		// 0: epoch / zero boundaries
		{
			id: 0, dt: i32(0), ts: i64(0), d0: bigInt64(0), d2: bigInt64(0), d38: bigInt64(0),
			flag: boolp(true), label: strp(""), status: strp("OPEN"),
			nested: &nestedValue{ndt: i32(0), nts: i64(0), nd: bigInt64(0)},
		},
		// 1: all nullable columns null
		{id: 1},
		// 2: minimum date/timestamp and 38-digit negative decimal boundaries
		{
			id: 2, dt: i32(-719162), ts: i64(unixNanos(time.Date(1900, 1, 1, 0, 0, 0, 0, time.UTC))),
			d0: bigInt64(-99999), d2: mustBig("-999999999999999999"),
			d38:  mustBig("-99999999999999999999999999999999999999"),
			flag: boolp(false), label: strp("ascii-edge"), status: strp("CLOSED"),
			nested: &nestedValue{
				ndt: i32(-719162),
				nts: i64(unixNanos(time.Date(1900, 1, 1, 0, 0, 0, 0, time.UTC))),
				nd:  bigInt64(-999999999999),
			},
		},
		// 3: maximum date/timestamp and 38-digit positive decimal boundaries
		{
			id: 3, dt: i32(2932896),
			ts: i64(unixNanos(time.Date(2100, 12, 31, 23, 59, 59, 999999999, time.UTC))),
			d0: bigInt64(99999), d2: mustBig("999999999999999999"),
			d38:  mustBig("99999999999999999999999999999999999999"),
			flag: boolp(true), label: strp("你好🚀世界"), status: strp("PENDING"),
			nested: &nestedValue{
				ndt: i32(2932896),
				nts: i64(unixNanos(time.Date(2100, 12, 31, 23, 59, 59, 999999999, time.UTC))),
				nd:  bigInt64(999999999999),
			},
		},
		// 4: pre-epoch date/timestamp with nanoseconds, null flag/label/status/nested
		{
			id: 4, dt: i32(-1),
			ts: i64(unixNanos(time.Date(1969, 12, 31, 23, 59, 59, 123456789, time.UTC))),
			d0: bigInt64(-1), d2: bigInt64(-1), d38: bigInt64(-1),
		},
		// 5: leap day and ORC timestamp base (2015-01-01)
		{
			id: 5, dt: i32(dayNumber(time.Date(2000, 2, 29, 0, 0, 0, 0, time.UTC))),
			ts: i64(unixNanos(time.Date(2015, 1, 1, 0, 0, 0, 0, time.UTC))),
			d0: bigInt64(1), d2: mustBig("123456789012345678"), d38: bigInt64(1),
			flag: boolp(false), label: strp("leap-day"), status: strp("UNKNOWN"),
			nested: &nestedValue{
				ndt: i32(dayNumber(time.Date(2000, 2, 29, 0, 0, 0, 0, time.UTC))),
				nts: i64(unixNanos(time.Date(2015, 1, 1, 0, 0, 0, 0, time.UTC))),
				nd:  bigInt64(-123456789012),
			},
		},
		// 6: post-2038 timestamp and 38-digit power-of-ten decimal
		{
			id: 6, dt: i32(dayNumber(time.Date(2038, 1, 19, 0, 0, 0, 0, time.UTC))),
			ts: i64(unixNanos(time.Date(2038, 1, 19, 3, 14, 7, 999999999, time.UTC))),
			d0: bigInt64(-99999), d2: mustBig("999999999999999999"),
			d38:  mustBig("10000000000000000000000000000000000000"),
			flag: boolp(true), label: strp("nanos-edge"), status: strp("OPEN"),
		},
		// 7: 1900 date, trailing-zero millisecond nanos, decimal with trailing zeros
		{
			id: 7, dt: i32(dayNumber(time.Date(1900, 1, 1, 0, 0, 0, 0, time.UTC))),
			ts: i64(unixNanos(time.Date(2024, 1, 1, 0, 0, 0, 123000000, time.UTC))),
			d0: bigInt64(-12345), d2: bigInt64(-123),
			d38:  mustBig("9999999999999999999999999999"),
			flag: boolp(false), label: strp("trailing-zeros"), status: strp("CLOSED"),
			nested: &nestedValue{
				ndt: i32(0),
				nts: i64(unixNanos(time.Date(2024, 1, 1, 0, 0, 0, 123000000, time.UTC))),
				nd:  bigInt64(0),
			},
		},
		// 8: one nanosecond after epoch
		{
			id: 8, dt: i32(0),
			ts: i64(unixNanos(time.Date(1970, 1, 1, 0, 0, 0, 1, time.UTC))),
			d0: bigInt64(99999), d2: mustBig("-999999999999999999"),
			d38:  mustBig("12345678901234567890123456789012345678"),
			flag: boolp(true), label: strp("one-nanosecond"), status: strp("UNKNOWN"),
		},
		// 9: pre-epoch trailing-zero negative nanos (1969-12-31T23:59:59.5)
		{
			id: 9, dt: i32(-1),
			ts: i64(unixNanos(time.Date(1969, 12, 31, 23, 59, 59, 500000000, time.UTC))),
			d0: bigInt64(0), d2: bigInt64(0), d38: bigInt64(0),
			flag: boolp(false), label: strp("pre-epoch-half"), status: strp("OPEN"),
			nested: &nestedValue{
				ndt: i32(-1),
				nts: i64(unixNanos(time.Date(1969, 12, 31, 23, 59, 59, 100000000, time.UTC))),
				nd:  bigInt64(123456789012),
			},
		},
		// 10: fractional timestamp just before the 2015 ORC base
		{
			id: 10, dt: i32(dayNumber(time.Date(2014, 12, 31, 0, 0, 0, 0, time.UTC))),
			ts: i64(unixNanos(time.Date(2014, 12, 31, 23, 59, 59, 123456789, time.UTC))),
			d0: bigInt64(1), d2: bigInt64(100), d38: bigInt64(10000000000),
			flag: boolp(true), label: strp("pre-base-fraction"), status: strp("PENDING"),
			nested: &nestedValue{
				ndt: i32(dayNumber(time.Date(2014, 12, 31, 0, 0, 0, 0, time.UTC))),
				nts: i64(unixNanos(time.Date(2014, 12, 31, 23, 59, 59, 100000000, time.UTC))),
				nd:  bigInt64(-1),
			},
		},
		// 11: one nanosecond before the 2015 ORC base
		{
			id: 11, dt: i32(dayNumber(time.Date(2014, 12, 31, 0, 0, 0, 0, time.UTC))),
			ts: i64(unixNanos(time.Date(2014, 12, 31, 23, 59, 59, 999999999, time.UTC))),
			d0: bigInt64(-1), d2: bigInt64(-100), d38: bigInt64(-10000000000),
			flag: boolp(false), label: strp("pre-base-one-ns"), status: strp("CLOSED"),
		},
	}

	const base38 = "1000000000000000000000000000000000000"
	nanosPatterns := []int64{
		0, 1, 999, 1_000, 1_000_000, 123_456_789,
		100_000_000, 10_000_000, 999_999_999, 500_000_000,
	}
	baseSec := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC).Unix()
	statuses := []string{"OPEN", "CLOSED", "PENDING", "UNKNOWN"}

	for i := len(rows); i < rowCount; i++ {
		row := e2eRow{id: int64(i)}
		if i%97 != 0 {
			row.dt = i32(int32((i*37)%40000 - 20000))
		}
		if i%89 != 0 {
			secs := baseSec + int64((i*37)%50_000_000)
			if i%23 == 0 {
				secs -= 86400 * 365 * 50
			}
			row.ts = i64(secs*1_000_000_000 + nanosPatterns[i%len(nanosPatterns)])
		}
		if i%101 != 0 {
			row.d0 = bigInt64(int64((i*7919)%199999 - 99999))
		}
		if i%103 != 0 {
			row.d2 = bigInt64(int64((i*104729)%1999999999999999998) - 999999999999999999)
		}
		if i%107 != 0 {
			v := new(big.Int).Add(mustBig(base38), bigInt64(int64((i%13)*7919)))
			if i%2 == 1 {
				v.Neg(v)
			}
			if i%19 == 0 {
				v = mustBig("99999999999999999999999999999999999999")
				if i%38 == 0 {
					v.Neg(v)
				}
			}
			row.d38 = v
		}
		if i%31 != 0 {
			row.flag = boolp(i%3 == 0)
		}
		if i%67 != 0 {
			var label string
			switch i % 5 {
			case 0:
				label = fmt.Sprintf("repeated-label-%02d", i%11)
			case 1:
				label = fmt.Sprintf("row-%05d", i)
			case 2:
				label = fmt.Sprintf("你好-世界-%d", i%7)
			case 3:
				label = fmt.Sprintf("mixed-αβγ-%d", i)
			default:
				label = fmt.Sprintf("row-%05d", i)
			}
			row.label = &label
		}
		if i%41 != 0 {
			row.status = strp(statuses[i%len(statuses)])
		}
		if i%13 != 0 {
			nested := &nestedValue{}
			if i%29 != 0 {
				nested.ndt = i32(int32((i*53)%30000 - 15000))
				secs := baseSec + int64((i*17)%5_000_000)
				nested.nts = i64(secs*1_000_000_000 + nanosPatterns[(i+3)%len(nanosPatterns)])
			}
			if i%37 != 0 {
				nested.nd = bigInt64(int64((i*1009)%1999999999999) - 999999999999)
			}
			row.nested = nested
		}
		rows = append(rows, row)
	}
	return rows
}

func formatDecimal(unscaled *big.Int, scale int) string {
	neg := unscaled.Sign() < 0
	digits := new(big.Int).Abs(unscaled).String()
	if scale == 0 {
		if neg && digits != "0" {
			return "-" + digits
		}
		return digits
	}
	if len(digits) <= scale {
		digits = strings.Repeat("0", scale-len(digits)+1) + digits
	}
	out := digits[:len(digits)-scale] + "." + digits[len(digits)-scale:]
	if neg {
		return "-" + out
	}
	return out
}

func canonInt32(v *int32) interface{} {
	if v == nil {
		return nil
	}
	return strconv.FormatInt(int64(*v), 10)
}

func canonInt64(v *int64) interface{} {
	if v == nil {
		return nil
	}
	return strconv.FormatInt(*v, 10)
}

func canonDecimal(v *big.Int, scale int) interface{} {
	if v == nil {
		return nil
	}
	return formatDecimal(v, scale)
}

func canonBool(v *bool) interface{} {
	if v == nil {
		return nil
	}
	return strconv.FormatBool(*v)
}

func canonString(v *string) interface{} {
	if v == nil {
		return nil
	}
	return *v
}

func canonicalRows(rows []e2eRow) [][]interface{} {
	out := make([][]interface{}, len(rows))
	for i, row := range rows {
		var nested interface{}
		if row.nested != nil {
			nested = map[string]interface{}{
				"ndt": canonInt32(row.nested.ndt),
				"nts": canonInt64(row.nested.nts),
				"nd":  canonDecimal(row.nested.nd, 3),
			}
		}
		out[i] = []interface{}{
			strconv.FormatInt(row.id, 10),
			canonInt32(row.dt),
			canonInt64(row.ts),
			canonDecimal(row.d0, 0),
			canonDecimal(row.d2, 2),
			canonDecimal(row.d38, 10),
			canonBool(row.flag),
			canonString(row.label),
			canonString(row.status),
			nested,
		}
	}
	return out
}

func dateArg(days *int32) interface{} {
	if days == nil {
		return nil
	}
	return time.Unix(int64(*days)*86400, 0).UTC()
}

func timestampArg(nanos *int64) interface{} {
	if nanos == nil {
		return nil
	}
	return time.Unix(0, *nanos).UTC()
}

func decimalArg(v *big.Int, scale int64) interface{} {
	if v == nil {
		return nil
	}
	return orc.NewDecimal(new(big.Int).Set(v), scale)
}

func boolArg(v *bool) interface{} {
	if v == nil {
		return nil
	}
	return *v
}

func stringArg(v *string) interface{} {
	if v == nil {
		return nil
	}
	return *v
}

func writerArgs(row e2eRow) []interface{} {
	var nested interface{}
	if row.nested != nil {
		nested = []interface{}{
			dateArg(row.nested.ndt),
			timestampArg(row.nested.nts),
			decimalArg(row.nested.nd, 3),
		}
	}
	return []interface{}{
		row.id,
		dateArg(row.dt),
		timestampArg(row.ts),
		decimalArg(row.d0, 0),
		decimalArg(row.d2, 2),
		decimalArg(row.d38, 10),
		boolArg(row.flag),
		stringArg(row.label),
		stringArg(row.status),
		nested,
	}
}

func goValueToCanonical(value interface{}, colType string, scale int) (interface{}, error) {
	if value == nil {
		return nil, nil
	}
	switch colType {
	case "int":
		v, ok := value.(int64)
		if !ok {
			return nil, fmt.Errorf("expected int64, got %T", value)
		}
		return strconv.FormatInt(v, 10), nil
	case "date":
		v, ok := value.(orc.Date)
		if !ok {
			return nil, fmt.Errorf("expected orc.Date, got %T", value)
		}
		return strconv.FormatInt(v.UTC().Unix()/86400, 10), nil
	case "timestamp":
		v, ok := value.(time.Time)
		if !ok {
			return nil, fmt.Errorf("expected time.Time, got %T", value)
		}
		return strconv.FormatInt(v.Unix()*1_000_000_000+int64(v.Nanosecond()), 10), nil
	case "decimal":
		v, ok := value.(orc.Decimal)
		if !ok {
			return nil, fmt.Errorf("expected orc.Decimal, got %T", value)
		}
		if int(v.Scale) != scale {
			return nil, fmt.Errorf("decimal scale = %d, want %d", v.Scale, scale)
		}
		return formatDecimal(v.Int, scale), nil
	case "boolean":
		v, ok := value.(bool)
		if !ok {
			return nil, fmt.Errorf("expected bool, got %T", value)
		}
		return strconv.FormatBool(v), nil
	case "string":
		v, ok := value.(string)
		if !ok {
			return nil, fmt.Errorf("expected string, got %T", value)
		}
		return v, nil
	default:
		return nil, fmt.Errorf("unsupported primitive type %s", colType)
	}
}

func goRowToCanonical(row []interface{}) ([]interface{}, error) {
	out := make([]interface{}, len(testSpec.Columns))
	for idx, col := range testSpec.Columns {
		if idx >= len(row) {
			return nil, fmt.Errorf("row has %d columns, want %d", len(row), len(testSpec.Columns))
		}
		if col.Type != "struct" {
			value, err := goValueToCanonical(row[idx], col.Type, col.Scale)
			if err != nil {
				return nil, fmt.Errorf("column %s: %w", col.Name, err)
			}
			out[idx] = value
			continue
		}
		if row[idx] == nil {
			out[idx] = nil
			continue
		}
		nested, ok := row[idx].(orc.Struct)
		if !ok {
			return nil, fmt.Errorf("column %s: expected orc.Struct, got %T", col.Name, row[idx])
		}
		nestedOut := make(map[string]interface{}, len(col.Fields))
		for _, field := range col.Fields {
			value, err := goValueToCanonical(nested[field.Name], field.Type, field.Scale)
			if err != nil {
				return nil, fmt.Errorf("column %s.%s: %w", col.Name, field.Name, err)
			}
			nestedOut[field.Name] = value
		}
		out[idx] = nestedOut
	}
	return out, nil
}

func readWithOrcGo(file string) ([][]interface{}, int, error) {
	r, err := orc.Open(file)
	if err != nil {
		return nil, 0, err
	}
	defer r.Close()
	stripes, err := r.NumStripes()
	if err != nil {
		return nil, 0, err
	}
	c := r.Select(r.Schema().Columns()...)
	var rows [][]interface{}
	for c.Stripes() {
		for c.Next() {
			canonical, err := goRowToCanonical(c.Row())
			if err != nil {
				return nil, stripes, err
			}
			rows = append(rows, canonical)
		}
	}
	if err := c.Err(); err != nil {
		return nil, stripes, err
	}
	return rows, stripes, nil
}

func loadJSONRows(file string) ([][]interface{}, error) {
	data, err := os.ReadFile(file)
	if err != nil {
		return nil, err
	}
	var rows [][]interface{}
	if err := json.Unmarshal(data, &rows); err != nil {
		return nil, err
	}
	return rows, nil
}

func compareCanonical(expected, observed [][]interface{}) error {
	if len(expected) != len(observed) {
		return fmt.Errorf("row count %d != expected %d", len(observed), len(expected))
	}
	for i := range expected {
		if len(expected[i]) != len(observed[i]) {
			return fmt.Errorf("row %d column count %d != expected %d", i, len(observed[i]), len(expected[i]))
		}
		for j := range expected[i] {
			if !reflect.DeepEqual(expected[i][j], observed[i][j]) {
				return fmt.Errorf("row %d column %s: got %#v, want %#v",
					i, testSpec.Columns[j].Name, observed[i][j], expected[i][j])
			}
		}
	}
	return nil
}

func fileSHA256(file string) (string, error) {
	data, err := os.ReadFile(file)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:]), nil
}

func runPython(python, script string, args ...string) (string, error) {
	cmd := exec.Command(python, append([]string{script}, args...)...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return string(out), fmt.Errorf("%w: %s", err, strings.TrimSpace(string(out)))
	}
	return string(out), nil
}

func TestOrcGoPyArrowCompatibility(t *testing.T) {
	python := os.Getenv("ORC_E2E_PYTHON")
	if python == "" {
		python = "python3"
	}
	artifactDir := os.Getenv("ORC_E2E_ARTIFACT_DIR")
	if artifactDir == "" {
		artifactDir = "artifacts"
	}
	absArtifactDir, err := filepath.Abs(artifactDir)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(absArtifactDir); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(absArtifactDir, 0o755); err != nil {
		t.Fatal(err)
	}

	versionOut, err := runPython(python, "verify_orc.py", "version")
	if err != nil {
		t.Fatalf("PyArrow reference tool unavailable (run with ORC_E2E_PYTHON pointing to a Python with pyarrow): %v", err)
	}
	var versionInfo map[string]string
	if err := json.Unmarshal([]byte(versionOut), &versionInfo); err != nil {
		t.Fatalf("parse version output: %v (%q)", err, versionOut)
	}

	schema, err := orc.ParseSchema(e2eSchemaString)
	if err != nil {
		t.Fatal(err)
	}
	dataset := buildDataset()
	if len(dataset) != rowCount {
		t.Fatalf("dataset has %d rows, want %d", len(dataset), rowCount)
	}
	expected := canonicalRows(dataset)

	specPath := filepath.Join(absArtifactDir, "spec.json")
	writeJSON(t, specPath, testSpec)
	expectedPath := filepath.Join(absArtifactDir, "expected.json")
	writeJSON(t, expectedPath, expected)
	expectedSHA, err := fileSHA256(expectedPath)
	if err != nil {
		t.Fatal(err)
	}

	report := e2eReport{
		Schema:         e2eSchemaString,
		ExpectedRows:   len(expected),
		ExpectedSHA256: expectedSHA,
		GoVersion:      runtime.Version(),
		PyArrowVersion: versionInfo["pyarrow"],
		PythonVersion:  versionInfo["python"],
	}

	codecs := []struct {
		name  string
		codec orc.CompressionCodec
	}{
		{"NONE", orc.CompressionNone{}},
		{"ZLIB", orc.CompressionZlib{}},
		{"SNAPPY", orc.CompressionSnappy{}},
		{"LZ4", orc.CompressionLz4{}},
		{"ZSTD", orc.CompressionZstd{}},
	}

	failures := 0
	record := func(check e2eCheck) {
		if check.Status != "ok" {
			failures++
			t.Logf("FAIL %s/%s: %s", check.Direction, check.Codec, check.Error)
		} else {
			t.Logf("PASS %s/%s rows=%d stripes=%d", check.Direction, check.Codec, check.Rows, check.Stripes)
		}
		report.Checks = append(report.Checks, check)
	}

	for _, cs := range codecs {
		lower := strings.ToLower(cs.name)
		// Direction 1: write with orc-go, read with PyArrow.
		orcGoFile := filepath.Join(absArtifactDir, fmt.Sprintf("written-by-orc-go-%s.orc", lower))
		check := e2eCheck{
			Codec:     cs.name,
			Direction: "orc-go->pyarrow",
			File:      filepath.Base(orcGoFile),
			Status:    "ok",
		}
		if err := writeWithOrcGo(orcGoFile, schema, cs.codec, dataset); err != nil {
			check.Status, check.Error = "failed", err.Error()
			record(check)
		} else {
			if sha, err := fileSHA256(orcGoFile); err != nil {
				check.Status, check.Error = "failed", err.Error()
			} else {
				check.SHA256 = sha
			}
			stripeFile, err := orc.Open(orcGoFile)
			if err != nil {
				check.Status, check.Error = "failed", err.Error()
			} else {
				check.Stripes, err = stripeFile.NumStripes()
				_ = stripeFile.Close()
				if err != nil {
					check.Status, check.Error = "failed", err.Error()
				} else if check.Stripes < 2 {
					check.Status = "failed"
					check.Error = fmt.Sprintf("expected multiple stripes, got %d", check.Stripes)
				}
			}
			if check.Status == "ok" {
				observedPath := filepath.Join(absArtifactDir, fmt.Sprintf("observed-by-pyarrow-%s.json", lower))
				if out, err := runPython(python, "verify_orc.py", "read",
					"--input", orcGoFile, "--spec", specPath, "--output", observedPath); err != nil {
					check.Status, check.Error = "failed", fmt.Sprintf("pyarrow read failed: %v (output: %s)", err, out)
				} else {
					observed, err := loadJSONRows(observedPath)
					if err != nil {
						check.Status, check.Error = "failed", err.Error()
					} else {
						check.Rows = len(observed)
						if err := compareCanonical(expected, observed); err != nil {
							check.Status, check.Error = "failed", err.Error()
						}
					}
				}
			}
			record(check)
		}

		// Direction 2: write with PyArrow, read with orc-go.
		pyarrowFile := filepath.Join(absArtifactDir, fmt.Sprintf("written-by-pyarrow-%s.orc", lower))
		check = e2eCheck{
			Codec:     cs.name,
			Direction: "pyarrow->orc-go",
			File:      filepath.Base(pyarrowFile),
			Status:    "ok",
		}
		if out, err := runPython(python, "verify_orc.py", "write",
			"--input", expectedPath, "--spec", specPath, "--output", pyarrowFile,
			"--compression", cs.name, "--stripe-size", "1024",
			"--block-size", "65536", "--batch-size", "128"); err != nil {
			check.Status, check.Error = "failed", fmt.Sprintf("pyarrow write failed: %v (output: %s)", err, out)
		} else {
			if sha, err := fileSHA256(pyarrowFile); err != nil {
				check.Status, check.Error = "failed", err.Error()
			} else {
				check.SHA256 = sha
			}
			observed, stripes, err := readWithOrcGo(pyarrowFile)
			if err != nil {
				check.Status, check.Error = "failed", err.Error()
			} else {
				check.Rows = len(observed)
				check.Stripes = stripes
				// PyArrow's ORC writer currently emits a single stripe for
				// compressed tables regardless of stripe_size; require multiple
				// stripes for the uncompressed reference file.
				if cs.name == "NONE" && stripes < 2 {
					check.Status = "failed"
					check.Error = fmt.Sprintf("expected multiple stripes, got %d", stripes)
				} else if err := compareCanonical(expected, observed); err != nil {
					check.Status, check.Error = "failed", err.Error()
				}
			}
		}
		record(check)
	}

	reportPath := filepath.Join(absArtifactDir, "report.json")
	writeJSON(t, reportPath, report)
	if failures > 0 {
		t.Fatalf("%d E2E compatibility checks failed; see %s", failures, reportPath)
	}
	t.Logf("E2E artifacts written to %s", absArtifactDir)
}

func writeWithOrcGo(file string, schema *orc.TypeDescription, codec orc.CompressionCodec, rows []e2eRow) error {
	f, err := os.Create(file)
	if err != nil {
		return err
	}
	w, err := orc.NewWriter(f, orc.SetSchema(schema), orc.SetCompression(codec), orc.SetStripeTargetSize(1))
	if err != nil {
		_ = f.Close()
		return err
	}
	for i, row := range rows {
		if err := w.Write(writerArgs(row)...); err != nil {
			_ = f.Close()
			return fmt.Errorf("row %d: %w", i, err)
		}
	}
	if err := w.Close(); err != nil {
		_ = f.Close()
		return err
	}
	return f.Close()
}

func writeJSON(t *testing.T, file string, v interface{}) {
	t.Helper()
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(v); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(file, buf.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
}
