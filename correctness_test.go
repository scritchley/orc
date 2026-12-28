package orc

import (
	"bytes"
	"io"
	"math/big"
	"reflect"
	"testing"
	"time"

	"github.com/wgzhao/orc-go/proto"
)

func readAllRows(t *testing.T, schema *TypeDescription, rows [][]interface{}, codec CompressionCodec) [][]interface{} {
	t.Helper()
	var buf bytes.Buffer
	w, err := NewWriter(&buf, SetSchema(schema), SetCompression(codec))
	if err != nil {
		t.Fatal(err)
	}
	for _, row := range rows {
		if err := w.Write(row...); err != nil {
			t.Fatalf("write row: %v", err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	r, err := NewReader(&bytesSizedReaderAt{bytes.NewBuffer(buf.Bytes())})
	if err != nil {
		t.Fatal(err)
	}
	c := r.Select(r.Schema().Columns()...)
	var out [][]interface{}
	for c.Stripes() {
		for c.Next() {
			row := append([]interface{}(nil), c.Row()...)
			out = append(out, row)
		}
	}
	if err := c.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

func mapEntriesToMap(entries []MapEntry) map[interface{}]interface{} {
	m := make(map[interface{}]interface{}, len(entries))
	for _, e := range entries {
		m[e.Key] = e.Value
	}
	return m
}

func TestMapRoundTripWithNullValues(t *testing.T) {
	schema, err := ParseSchema("struct<m:map<string,int>>")
	if err != nil {
		t.Fatal(err)
	}
	rows := [][]interface{}{
		{map[string]interface{}{"a": nil, "b": int64(2)}},
		{map[string]interface{}{"c": nil}},
		{map[string]interface{}{"d": int64(4), "e": int64(5), "f": int64(6)}},
		{[]MapEntry{{Key: "g", Value: int64(7)}, {Key: "h", Value: nil}}},
	}
	for _, codec := range []CompressionCodec{CompressionNone{}, CompressionSnappy{}, CompressionZstd{}} {
		t.Run(reflect.TypeOf(codec).String(), func(t *testing.T) {
			out := readAllRows(t, schema, rows, codec)
			if len(out) != len(rows) {
				t.Fatalf("got %d rows, want %d", len(out), len(rows))
			}
			wantMaps := []map[interface{}]interface{}{
				{"a": nil, "b": int64(2)},
				{"c": nil},
				{"d": int64(4), "e": int64(5), "f": int64(6)},
				{"g": int64(7), "h": nil},
			}
			for i := range wantMaps {
				entries, ok := out[i][0].([]MapEntry)
				if !ok {
					t.Fatalf("row %d: type %T, want []MapEntry", i, out[i][0])
				}
				if got := mapEntriesToMap(entries); !reflect.DeepEqual(got, wantMaps[i]) {
					t.Errorf("row %d: got %v, want %v", i, got, wantMaps[i])
				}
			}
		})
	}
}

func TestEmptyMapIsNotNull(t *testing.T) {
	schema, err := ParseSchema("struct<m:map<string,int>>")
	if err != nil {
		t.Fatal(err)
	}
	out := readAllRows(t, schema, [][]interface{}{{nil}, {map[string]int{}}, {[]MapEntry{}}}, CompressionNone{})
	if len(out) != 3 {
		t.Fatalf("got %d rows, want 3", len(out))
	}
	if out[0][0] != nil {
		t.Errorf("nil map read back as %#v, want nil", out[0][0])
	}
	for _, idx := range []int{1, 2} {
		entries, ok := out[idx][0].([]MapEntry)
		if !ok || len(entries) != 0 {
			t.Errorf("row %d: empty map read back as %#v (%T), want empty []MapEntry", idx, out[idx][0], out[idx][0])
		}
	}
}

func TestSelectStripeResetsState(t *testing.T) {
	r, err := Open("examples/demo-11-none.orc")
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()

	c := r.Select(r.Schema().Columns()...)
	if err := c.SelectStripe(0); err != nil {
		t.Fatal(err)
	}
	for c.Next() {
	}
	if err := c.Err(); err != nil {
		t.Fatal(err)
	}

	if err := c.SelectStripe(1); err != nil {
		t.Fatal(err)
	}
	count := 0
	for c.Next() {
		count++
	}
	if err := c.Err(); err != nil {
		t.Fatal(err)
	}
	if want := int(r.footer.Stripes[1].GetNumberOfRows()); count != want {
		t.Errorf("SelectStripe(1) yielded %d rows, want %d", count, want)
	}

	// SelectStripe(n) followed by Stripes() must move on to stripe n+1.
	if err := c.SelectStripe(0); err != nil {
		t.Fatal(err)
	}
	if !c.Stripes() {
		t.Fatalf("Stripes() failed: %v", c.Err())
	}
	count = 0
	for c.Next() {
		count++
	}
	if want := int(r.footer.Stripes[1].GetNumberOfRows()); count != want {
		t.Errorf("Stripes() after SelectStripe(0) yielded %d rows, want stripe 1 count %d", count, want)
	}

	if err := c.SelectStripe(-1); err == nil {
		t.Error("SelectStripe(-1) returned nil error")
	}
}

func TestCursorScanIntoPointers(t *testing.T) {
	r, err := Open("examples/demo-11-none.orc")
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()

	c := r.Select("_col0")
	if !c.Stripes() || !c.Next() {
		t.Fatalf("no rows: %v", c.Err())
	}
	want := c.Row()[0]
	var got int64
	if err := c.Scan(&got); err != nil {
		t.Fatal(err)
	}
	if got != want.(int64) {
		t.Errorf("Scan(&int64) = %d, want %d", got, want)
	}

	var iface interface{}
	if err := c.Scan(&iface); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(iface, want) {
		t.Errorf("Scan(&interface{}) = %#v, want %#v", iface, want)
	}

	var notPointer int64
	if err := c.Scan(notPointer); err == nil {
		t.Error("Scan(non-pointer) returned nil error")
	}
}

func TestDecimalValidation(t *testing.T) {
	schema, err := ParseSchema("struct<d:decimal(5,2)>")
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	w, err := NewWriter(&buf, SetSchema(schema), SetCompression(CompressionNone{}))
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Write(NewDecimal(bigIntFromString("123456"), 2)); err == nil {
		t.Error("expected precision error for 6-digit value in decimal(5,2)")
	}
	if err := w.Write(NewDecimal(bigIntFromString("123"), -1)); err == nil {
		t.Error("expected error for negative scale")
	}
	if err := w.Write(NewDecimal(bigIntFromString("123"), 39)); err == nil {
		t.Error("expected error for scale > 38")
	}
	if err := w.Write(NewDecimal(bigIntFromString("123"), 2)); err != nil {
		t.Fatalf("valid decimal rejected: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	r, err := NewReader(&bytesSizedReaderAt{bytes.NewBuffer(buf.Bytes())})
	if err != nil {
		t.Fatal(err)
	}
	c := r.Select("d")
	if !c.Stripes() || !c.Next() {
		t.Fatalf("no rows: %v", c.Err())
	}
	dec, ok := c.Row()[0].(Decimal)
	if !ok || dec.Int.String() != "123" || dec.Scale != 2 {
		t.Fatalf("got %#v, want 123 scale 2", c.Row()[0])
	}
	if c.Next() {
		t.Error("validation errors should not have written rows")
	}
}

func TestStructNullAndMapValues(t *testing.T) {
	schema, err := ParseSchema("struct<s:struct<a:int>,b:int>")
	if err != nil {
		t.Fatal(err)
	}
	rows := [][]interface{}{
		{nil, int64(1)},
		{[]interface{}{int64(2)}, int64(3)},
		{Struct{"a": int64(4)}, int64(5)},
	}
	out := readAllRows(t, schema, rows, CompressionSnappy{})
	if len(out) != len(rows) {
		t.Fatalf("got %d rows, want %d", len(out), len(rows))
	}
	if out[0][0] != nil || out[0][1] != int64(1) {
		t.Errorf("row 0 = %#v, want [nil, 1]", out[0])
	}
	s1, ok := out[1][0].(Struct)
	if !ok || s1["a"] != int64(2) {
		t.Errorf("row 1 struct = %#v, want a=2", out[1][0])
	}
	s2, ok := out[2][0].(Struct)
	if !ok || s2["a"] != int64(4) {
		t.Errorf("row 2 struct = %#v, want a=4", out[2][0])
	}
}

func TestUnionNilAndInvalidTag(t *testing.T) {
	schema, err := ParseSchema("struct<u:uniontype<int,string>>")
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	w, err := NewWriter(&buf, SetSchema(schema), SetCompression(CompressionNone{}))
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Write(UnionValue{Tag: 0, Value: int64(7)}); err != nil {
		t.Fatal(err)
	}
	if err := w.Write(nil); err != nil {
		t.Fatal(err)
	}
	if err := w.Write(UnionValue{Tag: 5, Value: int64(9)}); err == nil {
		t.Error("expected invalid tag error")
	}
	if err := w.Write(UnionValue{Tag: 1, Value: "ok"}); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	r, err := NewReader(&bytesSizedReaderAt{bytes.NewBuffer(buf.Bytes())})
	if err != nil {
		t.Fatal(err)
	}
	c := r.Select("u")
	var got []interface{}
	for c.Stripes() {
		for c.Next() {
			got = append(got, c.Row()[0])
		}
	}
	if err := c.Err(); err != nil {
		t.Fatal(err)
	}
	if len(got) != 3 {
		t.Fatalf("got %d rows, want 3: %#v", len(got), got)
	}
	if v, ok := got[0].(UnionValue); !ok || v.Tag != 0 || v.Value != int64(7) {
		t.Errorf("row 0 = %#v", got[0])
	}
	if got[1] != nil {
		t.Errorf("row 1 = %#v, want nil", got[1])
	}
	if v, ok := got[2].(UnionValue); !ok || v.Tag != 1 || v.Value != "ok" {
		t.Errorf("row 2 = %#v", got[2])
	}
}

func TestDateWriteUsesCalendarDateInLocation(t *testing.T) {
	schema, err := ParseSchema("struct<d:date>")
	if err != nil {
		t.Fatal(err)
	}
	plus8 := time.FixedZone("UTC+8", 8*3600)
	minus5 := time.FixedZone("UTC-5", -5*3600)
	rows := [][]interface{}{
		{time.Date(2020, 1, 2, 0, 0, 0, 0, plus8)},
		{time.Date(2020, 1, 2, 23, 0, 0, 0, minus5)},
	}
	out := readAllRows(t, schema, rows, CompressionNone{})
	want := time.Date(2020, 1, 2, 0, 0, 0, 0, time.UTC)
	for i, row := range out {
		d, ok := row[0].(Date)
		if !ok || !d.UTC().Equal(want) {
			t.Errorf("row %d = %v, want %s", i, row[0], want)
		}
	}
}

func TestTinyIntStatisticsUseSignedValues(t *testing.T) {
	schema, err := ParseSchema("struct<t:tinyint>")
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	w, err := NewWriter(&buf, SetSchema(schema), SetCompression(CompressionNone{}))
	if err != nil {
		t.Fatal(err)
	}
	for _, v := range []interface{}{byte(200), byte(255), int8(-5)} {
		if err := w.Write(v); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	r, err := NewReader(&bytesSizedReaderAt{bytes.NewBuffer(buf.Bytes())})
	if err != nil {
		t.Fatal(err)
	}
	st := r.Metadata().StripeStats[0].ColStats[1].GetIntStatistics()
	if st.GetMinimum() != -56 || st.GetMaximum() != -1 || st.GetSum() != -62 {
		t.Errorf("tinyint stats min=%d max=%d sum=%d, want -56/-1/-62", st.GetMinimum(), st.GetMaximum(), st.GetSum())
	}
}

func TestWriterCloseIdempotentAndRejectsWritesAfterClose(t *testing.T) {
	schema, err := ParseSchema("struct<i:int>")
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	w, err := NewWriter(&buf, SetSchema(schema), SetCompression(CompressionNone{}))
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Write(int64(1)); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	size := buf.Len()
	if err := w.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if buf.Len() != size {
		t.Errorf("second Close changed file size from %d to %d", size, buf.Len())
	}
	if err := w.Write(int64(2)); err == nil {
		t.Error("Write after Close returned nil error")
	}
	if err := w.Flush(); err == nil {
		t.Error("Flush after Close returned nil error")
	}
}

func TestNewWriterRequiresSchema(t *testing.T) {
	var buf bytes.Buffer
	if _, err := NewWriter(&buf); err == nil {
		t.Error("NewWriter without schema returned nil error")
	}
}

func bigIntFromString(s string) *big.Int {
	v, ok := new(big.Int).SetString(s, 10)
	if !ok {
		panic("invalid big int: " + s)
	}
	return v
}

func TestPreEpochTimestampEncodingIsTruncatedTowardZero(t *testing.T) {
	schema, err := ParseSchema("struct<ts:timestamp>")
	if err != nil {
		t.Fatal(err)
	}
	inputs := []time.Time{
		time.Unix(0, -876543211).UTC(),
		time.Unix(0, -500000000).UTC(),
		time.Unix(0, -1).UTC(),
		time.Date(2014, 12, 31, 23, 59, 59, 123456789, time.UTC),
		time.Date(1969, 12, 31, 23, 59, 59, 999999999, time.UTC),
	}
	var buf bytes.Buffer
	w, err := NewWriter(&buf, SetSchema(schema), SetCompression(CompressionNone{}))
	if err != nil {
		t.Fatal(err)
	}
	for _, ts := range inputs {
		if err := w.Write(ts); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	r, err := NewReader(&bytesSizedReaderAt{bytes.NewBuffer(buf.Bytes())})
	if err != nil {
		t.Fatal(err)
	}
	stripe, err := r.getStripe(0, 1)
	if err != nil {
		t.Fatal(err)
	}
	dataStream, _ := io.ReadAll(stripe.get(streamName{1, proto.Stream_DATA}))
	secondaryStream, _ := io.ReadAll(stripe.get(streamName{1, proto.Stream_SECONDARY}))
	dataReader := NewRunLengthIntegerReaderV2(bytes.NewReader(dataStream), true, false)
	secondaryReader := NewRunLengthIntegerReaderV2(bytes.NewReader(secondaryStream), false, false)
	for i, want := range inputs {
		if !dataReader.Next() || !secondaryReader.Next() {
			t.Fatalf("row %d: missing encoded value (data err=%v secondary err=%v)", i, dataReader.Err(), secondaryReader.Err())
		}
		secs := dataReader.Int()
		rawNanos := secondaryReader.Int()
		zeros := rawNanos & 0x7
		nanos := rawNanos >> 3
		if zeros != 0 {
			for j := int64(0); j <= zeros; j++ {
				nanos *= 10
			}
		}
		// Reassemble using the standard ORC signed-seconds + signed-nanos rule.
		got := time.Unix(TimestampBaseSeconds+secs, nanos).UTC()
		if !got.Equal(want) {
			t.Fatalf("row %d: encoded secs=%d nanos=%d decodes to %s, want %s",
				i, secs, nanos, got.Format(time.RFC3339Nano), want.Format(time.RFC3339Nano))
		}
		if want.Equal(time.Unix(0, -876543211).UTC()) {
			if secs != -TimestampBaseSeconds || nanos != -876543211 {
				t.Fatalf("pre-epoch split = (%d, %d), want (%d, %d)",
					secs, nanos, -TimestampBaseSeconds, int64(-876543211))
			}
		}
	}
	if dataReader.Err() != nil && dataReader.Err() != io.EOF {
		t.Fatal(dataReader.Err())
	}
}
