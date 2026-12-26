package orc

import (
	"bytes"
	"math/big"
	"testing"
	"time"
)

func TestWriterStatisticsCompatibility(t *testing.T) {
	schema, err := ParseSchema("struct<b:boolean,ts:timestamp,ti:tinyint,i:int,dec:decimal(5,0)>")
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	w, err := NewWriter(&buf, SetSchema(schema), SetCompression(CompressionSnappy{}))
	if err != nil {
		t.Fatal(err)
	}
	tsMin := time.Date(1000, 1, 1, 0, 0, 0, 0, time.UTC)
	tsMid := time.Date(2024, 1, 1, 0, 0, 0, 123456000, time.UTC)
	tsMax := time.Date(9999, 12, 31, 23, 59, 59, 999999000, time.UTC)
	rows := []struct {
		b   interface{}
		ts  time.Time
		ti  int8
		i   int64
		dec Decimal
	}{
		{true, tsMin, 127, 100, NewDecimal(big.NewInt(99999), 0)},
		{false, tsMid, -128, -100, NewDecimal(big.NewInt(-99999), 0)},
		{nil, tsMax, 5, 5, NewDecimal(big.NewInt(0), 0)},
		{true, tsMid, 0, 0, NewDecimal(big.NewInt(1), 0)},
	}
	for _, row := range rows {
		if err := w.Write(row.b, row.ts, row.ti, row.i, row.dec); err != nil {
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
	if r.footer.GetRowIndexStride() != 0 {
		t.Fatalf("RowIndexStride = %d, want 0 (row index disabled)", r.footer.GetRowIndexStride())
	}
	stats := r.Metadata().StripeStats[0].ColStats
	if len(stats) != 6 {
		t.Fatalf("column stats = %d, want 6", len(stats))
	}
	bStat := stats[1]
	if bStat.GetNumberOfValues() != 3 || !bStat.GetHasNull() {
		t.Fatalf("bool stats num=%d hasNull=%v, want 3/true", bStat.GetNumberOfValues(), bStat.GetHasNull())
	}
	if counts := bStat.GetBucketStatistics().GetCount(); len(counts) == 0 || counts[0] != 2 {
		t.Fatalf("bool bucket counts = %v, want [2]", counts)
	}
	tsStat := stats[2]
	if tsStat.GetNumberOfValues() != 4 || tsStat.GetHasNull() {
		t.Fatalf("timestamp base stats num=%d hasNull=%v, want 4/false", tsStat.GetNumberOfValues(), tsStat.GetHasNull())
	}
	ts := tsStat.GetTimestampStatistics()
	if ts.GetMinimumUtc() != tsMin.UnixMilli() || ts.GetMaximumUtc() != tsMax.UnixMilli()+1 {
		t.Fatalf("timestamp stats utc = [%d,%d], want [%d,%d]", ts.GetMinimumUtc(), ts.GetMaximumUtc(), tsMin.UnixMilli(), tsMax.UnixMilli()+1)
	}
	if ts.GetMinimum() != tsMin.UnixMilli() || ts.GetMaximum() != tsMax.UnixMilli()+1 {
		t.Fatalf("timestamp stats local = [%d,%d], want [%d,%d]", ts.GetMinimum(), ts.GetMaximum(), tsMin.UnixMilli(), tsMax.UnixMilli()+1)
	}
	ti := stats[3].GetIntStatistics()
	if ti.GetMinimum() != -128 || ti.GetMaximum() != 127 {
		t.Fatalf("tinyint stats = [%d,%d], want [-128,127]", ti.GetMinimum(), ti.GetMaximum())
	}
	ii := stats[4].GetIntStatistics()
	if ii.GetMinimum() != -100 || ii.GetMaximum() != 100 {
		t.Fatalf("int stats = [%d,%d], want [-100,100]", ii.GetMinimum(), ii.GetMaximum())
	}
	if _, err := r.Schema().GetField("dec"); err != nil {
		t.Fatalf("decimal(5,0) schema field missing: %v", err)
	}
}

func TestDecimalZeroScaleReaderSchema(t *testing.T) {
	schema, err := ParseSchema("struct<d:decimal(5,0)>")
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	w, err := NewWriter(&buf, SetSchema(schema), SetCompression(CompressionNone{}))
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Write(NewDecimal(big.NewInt(12345), 0)); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := NewReader(&bytesSizedReaderAt{bytes.NewBuffer(buf.Bytes())}); err != nil {
		t.Fatalf("NewReader on decimal(5,0) file: %v", err)
	}
}
