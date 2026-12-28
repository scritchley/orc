package orc

import (
	"bytes"
	"math"
	"testing"

	"github.com/wgzhao/orc-go/proto"
)

func TestStatisticsMapSparseIDs(t *testing.T) {
	stats := make(statisticsMap)
	stats.add(0, NewIntegerStatistics())
	stats.add(2, NewStringStatistics())
	got := stats.statistics()
	if len(got) != 3 {
		t.Fatalf("len(statistics) = %d, want 3", len(got))
	}
	if got[0] == nil || got[1] == nil || got[2] == nil {
		t.Fatalf("statistics contains nil entry: %#v", got)
	}

	var seen []int
	stats.forEach(func(i int, c ColumnStatistics) {
		seen = append(seen, i)
	})
	if len(seen) != 2 || seen[0] != 0 || seen[1] != 2 {
		t.Fatalf("forEach ids = %v, want [0 2]", seen)
	}
}

func TestWriterMapSparseIDs(t *testing.T) {
	w := make(writerMap)
	// Use a minimal TreeWriter stub for ordering checks.
	w.add(2, &stubOrderTreeWriter{id: 2})
	w.add(0, &stubOrderTreeWriter{id: 0})
	var seen []int
	if err := w.forEach(func(i int, tw TreeWriter) error {
		seen = append(seen, i)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(seen) != 2 || seen[0] != 0 || seen[1] != 2 {
		t.Fatalf("forEach ids = %v, want [0 2]", seen)
	}
	encs := w.encodings()
	if len(encs) != 2 {
		t.Fatalf("len(encodings) = %d, want 2", len(encs))
	}
}

type stubOrderTreeWriter struct {
	id int
}

func (s *stubOrderTreeWriter) Encoding() *proto.ColumnEncoding { return nil }
func (s *stubOrderTreeWriter) Write(interface{}) error         { return nil }
func (s *stubOrderTreeWriter) Close() error                    { return nil }
func (s *stubOrderTreeWriter) Flush() error                    { return nil }
func (s *stubOrderTreeWriter) Streams() []Stream               { return nil }
func (s *stubOrderTreeWriter) RowIndex() *proto.RowIndex       { return nil }
func (s *stubOrderTreeWriter) RecordPositions()                {}
func (s *stubOrderTreeWriter) Statistics() ColumnStatistics    { return NewBaseStatistics() }

func TestIntegerStatisticsUint64Overflow(t *testing.T) {
	s := NewIntegerStatistics()
	s.Add(uint64(math.MaxUint64))
	st := s.Statistics().GetIntStatistics()
	if st.Maximum != nil || st.Minimum != nil {
		t.Fatalf("overflowing uint64 should not affect int stats: %#v", st)
	}
	if s.Statistics().GetNumberOfValues() != 1 {
		t.Fatalf("numberOfValues = %d, want 1", s.Statistics().GetNumberOfValues())
	}
}

func TestSetCompressionPointerCodecs(t *testing.T) {
	schema, err := ParseSchema("struct<i:int>")
	if err != nil {
		t.Fatal(err)
	}
	cases := []CompressionCodec{
		&CompressionNone{},
		&CompressionSnappy{},
		&CompressionZlib{},
		&CompressionLz4{},
		&CompressionZstd{},
	}
	for _, codec := range cases {
		var buf bytes.Buffer
		w, err := NewWriter(&buf, SetSchema(schema), SetCompression(codec))
		if err != nil {
			t.Fatalf("%T: %v", codec, err)
		}
		if err := w.Write(int64(1)); err != nil {
			t.Fatalf("%T: %v", codec, err)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("%T: %v", codec, err)
		}
	}
	var zlibNil *CompressionZlib
	var buf bytes.Buffer
	if _, err := NewWriter(&buf, SetSchema(schema), SetCompression(zlibNil)); err == nil {
		t.Fatal("expected error for nil codec pointer")
	}
}

func TestNewBufferedWriterNilCodecDoesNotPanic(t *testing.T) {
	b := NewBufferedWriter(nil)
	if err := b.WriteByte('a'); err != nil {
		t.Fatal(err)
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestStringPositionErrorFormattingAtEnd(t *testing.T) {
	pos := NewStringPosition("varchar(")
	pos.position = pos.length
	if got := pos.String(); got == "" {
		t.Fatal("String() returned empty string")
	}
}
