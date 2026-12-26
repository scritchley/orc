package orc

import (
	"bytes"
	"compress/flate"
	"fmt"
	"io"
	"math"
	"math/big"
	"os"
	"testing"
	"time"
)

func allBytes256() []byte {
	b := make([]byte, 256)
	for i := range b {
		b[i] = byte(i)
	}
	return b
}

func mustBigInt(t *testing.T, s string) *big.Int {
	t.Helper()
	v, ok := new(big.Int).SetString(s, 10)
	if !ok {
		t.Fatalf("invalid big.Int %q", s)
	}
	return v
}

func equalFloat32Exact(a, b float32) bool {
	if math.IsNaN(float64(a)) && math.IsNaN(float64(b)) {
		return true
	}
	return math.Float32bits(a) == math.Float32bits(b)
}

func equalFloat64Exact(a, b float64) bool {
	if math.IsNaN(a) && math.IsNaN(b) {
		return true
	}
	return math.Float64bits(a) == math.Float64bits(b)
}

// TestPrimitiveTypeCalibration verifies exact round-trip accuracy and boundary
// values for every ORC primitive type across all supported compression codecs.
func TestPrimitiveTypeCalibration(t *testing.T) {
	schemaStr := "struct<" +
		"b_bool:boolean," +
		"i_tiny:tinyint," +
		"i_small:smallint," +
		"i_int:int," +
		"i_big:bigint," +
		"f_float:float," +
		"f_double:double," +
		"s_str:string," +
		"s_varchar:varchar(255)," +
		"s_char:char(16)," +
		"bin:binary," +
		"dt:date," +
		"ts:timestamp," +
		"dec:decimal(38,10)" +
		">"

	schema, err := ParseSchema(schemaStr)
	if err != nil {
		t.Fatal(err)
	}

	type calibRow struct {
		bBool    interface{}
		iTiny    interface{}
		iSmall   interface{}
		iInt     interface{}
		iBig     interface{}
		fFloat   interface{}
		fDouble  interface{}
		sStr     interface{}
		sVarchar interface{}
		sChar    interface{}
		bin      interface{}
		dt       interface{}
		ts       interface{}
		dec      interface{}
	}

	negZero32 := float32(math.Copysign(0, -1))
	negZero64 := math.Copysign(0, -1)

	rows := []calibRow{
		// Row 0: Zero / empty / epoch boundaries
		{
			bBool:    false,
			iTiny:    int8(0),
			iSmall:   int64(0),
			iInt:     int64(0),
			iBig:     int64(0),
			fFloat:   float32(0),
			fDouble:  float64(0),
			sStr:     "",
			sVarchar: "",
			sChar:    "",
			bin:      []byte{},
			dt:       time.Date(1970, 1, 1, 0, 0, 0, 0, time.UTC),
			ts:       time.Date(1970, 1, 1, 0, 0, 0, 0, time.UTC),
			dec:      NewDecimal(big.NewInt(0), 0),
		},
		// Row 1: All-nil row
		{},
		// Row 2: Minimum signed boundaries, -Inf, negative date & pre-epoch timestamp, min 38-digit decimal
		{
			bBool:    true,
			iTiny:    int8(math.MinInt8),
			iSmall:   int64(math.MinInt16),
			iInt:     int64(math.MinInt32),
			iBig:     int64(math.MinInt64),
			fFloat:   float32(math.Inf(-1)),
			fDouble:  math.Inf(-1),
			sStr:     "\x00\t\n\rcontrol-chars",
			sVarchar: "你好🚀世界-utf8",
			sChar:    "A",
			bin:      []byte{0x00},
			dt:       time.Date(1969, 12, 31, 0, 0, 0, 0, time.UTC),
			ts:       time.Date(1969, 12, 31, 23, 59, 59, 0, time.UTC),
			dec:      NewDecimal(mustBigInt(t, "-99999999999999999999999999999999999999"), 10),
		},
		// Row 3: Maximum signed boundaries, +Inf, far-future date & timestamp, max 38-digit decimal
		{
			bBool:    false,
			iTiny:    int8(math.MaxInt8),
			iSmall:   int64(math.MaxInt16),
			iInt:     int64(math.MaxInt32),
			iBig:     int64(math.MaxInt64),
			fFloat:   float32(math.Inf(1)),
			fDouble:  math.Inf(1),
			sStr:     string(bytes.Repeat([]byte("long-ascii-"), 6000)),
			sVarchar: "max-varchar-value",
			sChar:    "0123456789abcdef",
			bin:      allBytes256(),
			dt:       time.Date(9999, 12, 31, 0, 0, 0, 0, time.UTC),
			ts:       time.Date(2100, 12, 31, 23, 59, 59, 999999999, time.UTC),
			dec:      NewDecimal(mustBigInt(t, "99999999999999999999999999999999999999"), 10),
		},
		// Row 4: -1 / +1 / -0.0 / smallest nonzero floats / ORC TimestampBase (2015-01-01) / sub-nanosecond patterns
		{
			bBool:    true,
			iTiny:    int8(-1),
			iSmall:   int64(-1),
			iInt:     int64(-1),
			iBig:     int64(-1),
			fFloat:   negZero32,
			fDouble:  negZero64,
			sStr:     "你好世界🌍日本語한국어",
			sVarchar: "trailing spaces   ",
			sChar:    "   leading",
			bin:      []byte{0xff},
			dt:       time.Date(2000, 2, 29, 0, 0, 0, 0, time.UTC),
			ts:       time.Date(2015, 1, 1, 0, 0, 0, 0, time.UTC),
			dec:      NewDecimal(big.NewInt(-1), 10),
		},
		// Row 5: NaN, MaxFloat, 1900 date, pre-2015 nanosecond boundary, int64 max mantissa
		{
			bBool:    true,
			iTiny:    int8(1),
			iSmall:   int64(1),
			iInt:     int64(1),
			iBig:     int64(1),
			fFloat:   float32(math.NaN()),
			fDouble:  math.NaN(),
			sStr:     "single",
			sVarchar: "v",
			sChar:    "c",
			bin:      bytes.Repeat([]byte{0xde, 0xad, 0xbe, 0xef}, 16*1024),
			dt:       time.Date(1900, 1, 1, 0, 0, 0, 0, time.UTC),
			ts:       time.Date(2014, 12, 31, 23, 59, 59, 999999999, time.UTC),
			dec:      NewDecimal(big.NewInt(math.MaxInt64), 6),
		},
		// Row 6: Subnormal floats, 2038 boundary, trailing-zero nanos, int64 min mantissa
		{
			bBool:    false,
			iTiny:    byte(200), // unsigned byte -> int8(-56)
			iSmall:   int64(math.MaxInt16 - 1),
			iInt:     int64(math.MinInt32 + 1),
			iBig:     int64(math.MinInt64 + 1),
			fFloat:   float32(math.SmallestNonzeroFloat32),
			fDouble:  math.SmallestNonzeroFloat64,
			sStr:     "repeat-dict-candidate",
			sVarchar: "repeat-dict-candidate",
			sChar:    "repeat-dict",
			bin:      []byte("binary-payload"),
			dt:       time.Date(2038, 1, 19, 0, 0, 0, 0, time.UTC),
			ts:       time.Date(2038, 1, 19, 3, 14, 7, 100000000, time.UTC),
			dec:      NewDecimal(big.NewInt(math.MinInt64), 0),
		},
		// Row 7: -MaxFloat, year 0001 date, 1ns timestamp, scale=20 decimal
		{
			bBool:    true,
			iTiny:    int8(42),
			iSmall:   int64(math.MinInt16 + 1),
			iInt:     int64(math.MaxInt32 - 1),
			iBig:     int64(math.MaxInt64 - 1),
			fFloat:   float32(-math.MaxFloat32),
			fDouble:  -math.MaxFloat64,
			sStr:     "repeat-dict-candidate",
			sVarchar: "repeat-dict-candidate",
			sChar:    "repeat-dict",
			bin:      []byte{},
			dt:       time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC),
			ts:       time.Date(2026, 6, 15, 12, 30, 45, 1, time.UTC),
			dec:      NewDecimal(big.NewInt(12345), 20),
		},
		// Row 8: Pre-1970 timestamp WITH non-zero nanoseconds (classic ORC boundary!)
		{
			bBool:    false,
			iTiny:    int8(-127),
			iSmall:   int64(12345),
			iInt:     int64(-987654321),
			iBig:     int64(123456789012345),
			fFloat:   float32(math.MaxFloat32),
			fDouble:  math.MaxFloat64,
			sStr:     "end",
			sVarchar: "end",
			sChar:    "end",
			bin:      []byte{0x01, 0x02, 0x03},
			dt:       time.Date(1950, 7, 4, 0, 0, 0, 0, time.UTC),
			ts:       time.Date(1969, 12, 31, 23, 59, 59, 123456789, time.UTC),
			dec:      NewDecimal(big.NewInt(-8361232), 4),
		},
	}

	codecs := []struct {
		name  string
		codec CompressionCodec
	}{
		{"None", CompressionNone{}},
		{"Zlib", CompressionZlib{Level: flate.DefaultCompression}},
		{"Snappy", CompressionSnappy{}},
		{"LZ4", CompressionLz4{}},
		{"Zstd", CompressionZstd{}},
	}

	cols := []string{
		"b_bool", "i_tiny", "i_small", "i_int", "i_big",
		"f_float", "f_double", "s_str", "s_varchar", "s_char",
		"bin", "dt", "ts", "dec",
	}

	for _, tc := range codecs {
		t.Run(tc.name, func(t *testing.T) {
			f, err := os.CreateTemp("", "orc-calib-"+tc.name+"-*.orc")
			if err != nil {
				t.Fatal(err)
			}
			filename := f.Name()
			defer os.Remove(filename)
			defer f.Close()

			w, err := NewWriter(f, SetSchema(schema), SetCompression(tc.codec))
			if err != nil {
				t.Fatal(err)
			}

			for i, r := range rows {
				if err := w.Write(
					r.bBool, r.iTiny, r.iSmall, r.iInt, r.iBig,
					r.fFloat, r.fDouble, r.sStr, r.sVarchar, r.sChar,
					r.bin, r.dt, r.ts, r.dec,
				); err != nil {
					t.Fatalf("row %d Write error: %v", i, err)
				}
			}
			if err := w.Close(); err != nil {
				t.Fatalf("Close error: %v", err)
			}

			r, err := Open(filename)
			if err != nil {
				t.Fatalf("Open error: %v", err)
			}
			defer r.Close()

			if got := r.Schema().String(); got != schemaStr {
				t.Fatalf("Schema = %s, want %s", got, schemaStr)
			}

			c := r.Select(cols...)
			idx := 0
			for c.Stripes() {
				for c.Next() {
					if idx >= len(rows) {
						t.Fatalf("unexpected extra row %d", idx)
					}
					got := c.Row()
					want := rows[idx]

					// 0: boolean
					if got[0] != want.bBool {
						t.Errorf("row %d bool = %v (%T), want %v (%T)", idx, got[0], got[0], want.bBool, want.bBool)
					}
					// 1: tinyint
					var wantTiny interface{} = want.iTiny
					if b, ok := want.iTiny.(byte); ok {
						wantTiny = int8(b)
					}
					if got[1] != wantTiny {
						t.Errorf("row %d tinyint = %v (%T), want %v (%T)", idx, got[1], got[1], wantTiny, wantTiny)
					}
					// 2, 3, 4: smallint, int, bigint
					for colIdx, wv := range []interface{}{want.iSmall, want.iInt, want.iBig} {
						if got[2+colIdx] != wv {
							t.Errorf("row %d %s = %v (%T), want %v (%T)", idx, cols[2+colIdx], got[2+colIdx], got[2+colIdx], wv, wv)
						}
					}
					// 5: float32 (exact bit-level comparison including -0.0 and NaN)
					if want.fFloat == nil {
						if got[5] != nil {
							t.Errorf("row %d float = %v, want nil", idx, got[5])
						}
					} else {
						gf, ok := got[5].(Float)
						if !ok || !equalFloat32Exact(float32(gf), want.fFloat.(float32)) {
							t.Errorf("row %d float = %v (%T, bits=%08x), want %v (bits=%08x)",
								idx, got[5], got[5], math.Float32bits(float32(gf)), want.fFloat, math.Float32bits(want.fFloat.(float32)))
						}
					}
					// 6: float64 (exact bit-level comparison including -0.0 and NaN)
					if want.fDouble == nil {
						if got[6] != nil {
							t.Errorf("row %d double = %v, want nil", idx, got[6])
						}
					} else {
						gd, ok := got[6].(Double)
						if !ok || !equalFloat64Exact(float64(gd), want.fDouble.(float64)) {
							t.Errorf("row %d double = %v (%T, bits=%016x), want %v (bits=%016x)",
								idx, got[6], got[6], math.Float64bits(float64(gd)), want.fDouble, math.Float64bits(want.fDouble.(float64)))
						}
					}
					// 7, 8, 9: string, varchar, char
					for colIdx, wv := range []interface{}{want.sStr, want.sVarchar, want.sChar} {
						if got[7+colIdx] != wv {
							t.Errorf("row %d %s = %q, want %q", idx, cols[7+colIdx], got[7+colIdx], wv)
						}
					}
					// 10: binary
					if want.bin == nil {
						if got[10] != nil {
							t.Errorf("row %d binary = %v, want nil", idx, got[10])
						}
					} else {
						gb, ok := got[10].([]byte)
						if !ok || !bytes.Equal(gb, want.bin.([]byte)) {
							t.Errorf("row %d binary mismatch: len=%d, want len=%d", idx, len(gb), len(want.bin.([]byte)))
						}
					}
					// 11: date
					if want.dt == nil {
						if got[11] != nil {
							t.Errorf("row %d date = %v, want nil", idx, got[11])
						}
					} else {
						gd, ok := got[11].(Date)
						if !ok {
							t.Errorf("row %d date type = %T, want Date", idx, got[11])
						} else if !gd.UTC().Equal(want.dt.(time.Time)) {
							t.Errorf("row %d date = %s, want %s", idx, gd.UTC().Format("2006-01-02"), want.dt.(time.Time).Format("2006-01-02"))
						}
					}
					// 12: timestamp
					if want.ts == nil {
						if got[12] != nil {
							t.Errorf("row %d timestamp = %v, want nil", idx, got[12])
						}
					} else {
						gt, ok := got[12].(time.Time)
						if !ok {
							t.Errorf("row %d timestamp type = %T, want time.Time", idx, got[12])
						} else if !gt.UTC().Equal(want.ts.(time.Time)) {
							t.Errorf("row %d timestamp = %s, want %s", idx, gt.UTC().Format(time.RFC3339Nano), want.ts.(time.Time).Format(time.RFC3339Nano))
						}
					}
					// 13: decimal
					if want.dec == nil {
						if got[13] != nil {
							t.Errorf("row %d decimal = %v, want nil", idx, got[13])
						}
					} else {
						gd, ok := got[13].(Decimal)
						wd := want.dec.(Decimal)
						if !ok {
							t.Errorf("row %d decimal type = %T, want Decimal", idx, got[13])
						} else if gd.Int.Cmp(wd.Int) != 0 || gd.Scale != wd.Scale {
							t.Errorf("row %d decimal = (%s, scale=%d), want (%s, scale=%d)",
								idx, gd.Int, gd.Scale, wd.Int, wd.Scale)
						}
					}
					idx++
				}
			}
			if err := c.Err(); err != nil && err != io.EOF {
				t.Fatalf("cursor error: %v", err)
			}
			if idx != len(rows) {
				t.Fatalf("read %d rows, want %d", idx, len(rows))
			}
		})
	}
}

// TestRLEAndNullBoundaryPatterns exercises long repeat runs, long literal runs,
// all-null columns, and dictionary vs direct string encoding transitions.
func TestRLEAndNullBoundaryPatterns(t *testing.T) {
	schema, err := ParseSchema("struct<b:boolean,t:tinyint,i:bigint,s_dict:string,s_direct:string,bin:binary,all_null:decimal(18,2)>")
	if err != nil {
		t.Fatal(err)
	}

	f, err := os.CreateTemp("", "orc-rle-boundary-*.orc")
	if err != nil {
		t.Fatal(err)
	}
	filename := f.Name()
	defer os.Remove(filename)
	defer f.Close()

	w, err := NewWriter(f, SetSchema(schema), SetCompression(CompressionLz4{}))
	if err != nil {
		t.Fatal(err)
	}

	const totalRows = 1200 // exceeds RLE max repeat (130), max literal (512), and tests both dict & direct strings
	for i := 0; i < totalRows; i++ {
		var bVal bool
		var tVal int8
		var iVal int64
		switch {
		case i < 300:
			// Constant repeat runs
			bVal = true
			tVal = 127
			iVal = 42
		case i < 600:
			// Monotonic delta runs
			bVal = false
			tVal = int8(i % 127)
			iVal = int64(i) * 1000
		case i < 900:
			// Alternating negative/positive wide values
			bVal = i%2 == 0
			tVal = int8(-128 + (i % 256))
			if i%2 == 0 {
				iVal = math.MaxInt64 - int64(i)
			} else {
				iVal = math.MinInt64 + int64(i)
			}
		default:
			// Mixed with nulls on even rows
			if i%2 == 0 {
				if err := w.Write(nil, nil, nil, nil, nil, nil, nil); err != nil {
					t.Fatal(err)
				}
				continue
			}
			bVal = true
			tVal = -1
			iVal = -int64(i)
		}

		sDict := fmt.Sprintf("cat-%d", i%5)
		sDirect := fmt.Sprintf("unique-high-cardinality-row-%06d", i)
		binVal := []byte(fmt.Sprintf("bin-%04d", i))
		if i%17 == 0 {
			binVal = []byte{}
		}
		if err := w.Write(bVal, tVal, iVal, sDict, sDirect, binVal, nil); err != nil {
			t.Fatalf("row %d write failed: %v", i, err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	r, err := Open(filename)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()

	c := r.Select("b", "t", "i", "s_dict", "s_direct", "bin", "all_null")
	idx := 0
	for c.Stripes() {
		for c.Next() {
			row := c.Row()
			if row[6] != nil {
				t.Fatalf("row %d all_null = %v, want nil", idx, row[6])
			}
			if idx >= 900 && idx%2 == 0 {
				for col := 0; col < 6; col++ {
					if row[col] != nil {
						t.Fatalf("row %d col %d = %v, want nil", idx, col, row[col])
					}
				}
				idx++
				continue
			}
			wantDict := fmt.Sprintf("cat-%d", idx%5)
			wantDirect := fmt.Sprintf("unique-high-cardinality-row-%06d", idx)
			if row[3] != wantDict {
				t.Fatalf("row %d s_dict = %v, want %v", idx, row[3], wantDict)
			}
			if row[4] != wantDirect {
				t.Fatalf("row %d s_direct = %v, want %v", idx, row[4], wantDirect)
			}
			wantBin := []byte(fmt.Sprintf("bin-%04d", idx))
			if idx%17 == 0 {
				wantBin = []byte{}
			}
			if !bytes.Equal(row[5].([]byte), wantBin) {
				t.Fatalf("row %d bin = %x, want %x", idx, row[5], wantBin)
			}
			idx++
		}
	}
	if err := c.Err(); err != nil && err != io.EOF {
		t.Fatal(err)
	}
	if idx != totalRows {
		t.Fatalf("read %d rows, want %d", idx, totalRows)
	}
}
