package orc

import (
	"bytes"
	"compress/flate"
	"errors"
	"io"
	"math"
	"os"
	"testing"

	gproto "github.com/golang/protobuf/proto"

	"github.com/wgzhao/orc-go/proto"
)

func makeValidOrc(t *testing.T) []byte {
	t.Helper()
	schema, err := ParseSchema("struct<a:int>")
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
	return buf.Bytes()
}

func TestNewReaderRejectsInvalidFiles(t *testing.T) {
	tests := []struct {
		name string
		data []byte
	}{
		{"empty", nil},
		{"tiny", []byte{0}},
		{"short", []byte("ORC")},
		{"bad header magic", func() []byte {
			b := makeValidOrc(t)
			b[0] = 'X'
			return b
		}()},
		{"truncated valid file", func() []byte {
			b := makeValidOrc(t)
			return b[:len(b)/2]
		}()},
		{"zero postscript length", func() []byte {
			b := makeValidOrc(t)
			b[len(b)-1] = 0
			return b
		}()},
		{"oversized postscript length", func() []byte {
			return []byte{0, 0, 255}
		}()},
		{"bad postscript magic", func() []byte {
			ps := &proto.PostScript{
				Magic:                ptrStr("BAD"),
				FooterLength:         ptrUint64(0),
				MetadataLength:       ptrUint64(0),
				Compression:          proto.CompressionKind_NONE.Enum(),
				CompressionBlockSize: ptrUint64(DefaultCompressionChunkSize),
			}
			raw, err := gproto.Marshal(ps)
			if err != nil {
				t.Fatal(err)
			}
			data := append([]byte("ORC"), raw...)
			return append(data, byte(len(raw)))
		}()},
		{"huge footer length", func() []byte {
			ps := &proto.PostScript{
				Magic:                ptrStr("ORC"),
				FooterLength:         ptrUint64(math.MaxUint64),
				MetadataLength:       ptrUint64(0),
				Compression:          proto.CompressionKind_NONE.Enum(),
				CompressionBlockSize: ptrUint64(DefaultCompressionChunkSize),
			}
			raw, err := gproto.Marshal(ps)
			if err != nil {
				t.Fatal(err)
			}
			data := append([]byte("ORC"), raw...)
			return append(data, byte(len(raw)))
		}()},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			defer func() {
				if p := recover(); p != nil {
					t.Fatalf("NewReader panicked: %v", p)
				}
			}()
			if _, err := NewReader(&bytesSizedReaderAt{bytes.NewBuffer(tc.data)}); err == nil {
				t.Fatal("expected error")
			}
		})
	}
}

func TestMalformedSchemaRejected(t *testing.T) {
	r := &Reader{}
	intType := &proto.Type{Kind: proto.Type_INT.Enum()}
	tests := []struct {
		name  string
		types []*proto.Type
	}{
		{
			name:  "out of range subtype",
			types: []*proto.Type{{Kind: proto.Type_LIST.Enum(), Subtypes: []uint32{99}}},
		},
		{
			name:  "cyclic subtype",
			types: []*proto.Type{{Kind: proto.Type_LIST.Enum(), Subtypes: []uint32{0}}},
		},
		{
			name: "struct field names mismatch",
			types: []*proto.Type{
				{Kind: proto.Type_STRUCT.Enum(), Subtypes: []uint32{1, 1}, FieldNames: []string{"only_one"}},
				intType,
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			defer func() {
				if p := recover(); p != nil {
					t.Fatalf("createSchema panicked: %v", p)
				}
			}()
			if _, err := r.createSchema(tc.types, 0); err == nil {
				t.Fatal("expected error")
			}
		})
	}
}

func TestSelectStripeNegativeIndex(t *testing.T) {
	r, err := Open("examples/demo-11-none.orc")
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	c := r.Select("_col0")
	if err := c.SelectStripe(-1); err == nil {
		t.Fatal("expected error for negative stripe index")
	}
}

func TestRowIndexMissingStreamReturnsError(t *testing.T) {
	data := makeValidOrc(t)
	r, err := NewReader(&bytesSizedReaderAt{bytes.NewBuffer(data)})
	if err != nil {
		t.Fatal(err)
	}
	c := r.Select("a")
	if !c.Stripes() {
		t.Fatalf("Stripes failed: %v", c.Err())
	}
	if _, err := c.RowIndex("a"); err == nil {
		t.Fatal("expected error for missing row index stream")
	}
}

func TestReaderCloseReleasesFile(t *testing.T) {
	f, err := os.CreateTemp("", "orc-close-*.orc")
	if err != nil {
		t.Fatal(err)
	}
	filename := f.Name()
	defer os.Remove(filename)
	schema, err := ParseSchema("struct<a:int>")
	if err != nil {
		t.Fatal(err)
	}
	w, err := NewWriter(f, SetSchema(schema), SetCompression(CompressionNone{}))
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Write(int64(1)); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	r, err := Open(filename)
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := r.r.ReadAt(make([]byte, 1), 0); err == nil {
		t.Fatal("underlying file is still open after Reader.Close")
	}
	if err := r.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}

func TestMalformedPatchedBaseReturnsError(t *testing.T) {
	data := []byte{0x80, 0x00, 0x00, 0x00, 0x00, 0x00}
	r := NewRunLengthIntegerReaderV2(bytes.NewReader(data), false, false)
	defer func() {
		if p := recover(); p != nil {
			t.Fatalf("patched-base reader panicked: %v", p)
		}
	}()
	if r.Next() {
		_ = r.Int()
	}
	if r.Err() == nil {
		t.Fatal("expected error for malformed patched-base stream")
	}
}

func TestRunLengthByteReaderRecordsErrors(t *testing.T) {
	b := NewRunLengthByteReader(bytes.NewReader([]byte{0x80}))
	if !b.Next() {
		t.Fatal("expected next run")
	}
	_ = b.Byte()
	if b.Err() == nil {
		t.Fatal("expected error for truncated literal run")
	}
	if b.Next() {
		t.Fatal("Next should return false after error")
	}
}

func TestRunLengthIntegerReaderRecordsErrors(t *testing.T) {
	r := NewRunLengthIntegerReader(bytes.NewReader([]byte{0x80}), false)
	if !r.Next() {
		t.Fatal("expected next run")
	}
	_ = r.Int()
	if r.Err() == nil {
		t.Fatal("expected error for truncated literal run")
	}
	if r.Next() {
		t.Fatal("Next should return false after error")
	}
}

func TestVarintLimits(t *testing.T) {
	overflow := bytes.Repeat([]byte{0x80}, 20)
	if _, err := readVulong(bytes.NewReader(overflow)); err == nil {
		t.Fatal("readVulong accepted overflowing varint")
	}
	if _, err := readUnsignedVInt(bytes.NewReader(overflow)); err == nil {
		t.Fatal("readUnsignedVInt accepted overflowing varint")
	}
	if _, err := decodeBase128Varint(bytes.NewReader(bytes.Repeat([]byte{0x80}, 300))); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("decodeBase128Varint error = %v, want ErrCorrupt", err)
	}
}

type stubTreeReader struct {
	next bool
	err  error
}

func (s stubTreeReader) Next() bool         { return s.next }
func (s stubTreeReader) Value() interface{} { return nil }
func (s stubTreeReader) Err() error         { return s.err }

func TestUnionMalformedTagReturnsError(t *testing.T) {
	u, err := NewUnionTreeReader(nil, bytes.NewReader([]byte{0x00, 5}), []TreeReader{stubTreeReader{}, stubTreeReader{}})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if p := recover(); p != nil {
			t.Fatalf("UnionTreeReader panicked: %v", p)
		}
	}()
	if !u.Next() {
		t.Fatal("expected Next true")
	}
	if v := u.Value(); v != nil {
		t.Fatalf("Value = %#v, want nil", v)
	}
	if u.Err() == nil {
		t.Fatal("expected error for out-of-range union tag")
	}
}

type stubIntegerReader struct {
	value int64
	err   error
}

func (s stubIntegerReader) Next() bool         { return true }
func (s stubIntegerReader) Value() interface{} { return s.value }
func (s stubIntegerReader) Err() error         { return s.err }
func (s stubIntegerReader) Int() int64         { return s.value }

func TestStringDirectInvalidLength(t *testing.T) {
	for _, l := range []int64{-1, 1 << 40} {
		s := &StringDirectTreeReader{
			length: stubIntegerReader{value: l},
			data:   bytes.NewReader([]byte("abc")),
		}
		if got := s.String(); got != "" {
			t.Errorf("String() with length %d = %q, want empty", l, got)
		}
		if s.err == nil {
			t.Errorf("String() with length %d did not record an error", l)
		}
	}
}

func TestZlibDecompressedChunkLimit(t *testing.T) {
	var compressed bytes.Buffer
	fw, err := flate.NewWriter(&compressed, flate.DefaultCompression)
	if err != nil {
		t.Fatal(err)
	}
	chunk := make([]byte, maxChunkLength+1024)
	if _, err := fw.Write(chunk); err != nil {
		t.Fatal(err)
	}
	if err := fw.Close(); err != nil {
		t.Fatal(err)
	}
	header, err := compressionHeader(compressed.Len(), false)
	if err != nil {
		t.Fatal(err)
	}
	payload := append(header, compressed.Bytes()...)
	dec := CompressionZlib{}.Decoder(bytes.NewReader(payload))
	if _, err := io.ReadAll(dec); err == nil {
		t.Fatal("expected decompressed chunk limit error")
	}
}

func FuzzNewReader(f *testing.F) {
	f.Add([]byte{})
	f.Add([]byte("ORC"))
	f.Add(makeValidOrcFuzz())
	f.Add([]byte{0, 0, 0, 0, 255})
	f.Fuzz(func(t *testing.T, data []byte) {
		r, err := NewReader(&bytesSizedReaderAt{bytes.NewBuffer(append([]byte(nil), data...))})
		if err != nil {
			return
		}
		defer r.Close()
		c := r.Select(r.Schema().Columns()...)
		for i := 0; i < 4 && c.Stripes(); i++ {
			for j := 0; j < 100 && c.Next(); j++ {
			}
		}
		_ = c.Err()
	})
}

func makeValidOrcFuzz() []byte {
	schema, _ := ParseSchema("struct<a:int,s:string,m:map<string,int>>")
	var buf bytes.Buffer
	w, err := NewWriter(&buf, SetSchema(schema), SetCompression(CompressionNone{}))
	if err != nil {
		return nil
	}
	_ = w.Write(int64(1), "x", map[string]int{"a": 1})
	_ = w.Close()
	return buf.Bytes()
}

func FuzzRunLengthIntegerReaderV2(f *testing.F) {
	f.Add([]byte{0x80, 0, 0, 0, 0, 0})
	f.Add([]byte{0x00, 0x00, 0x00})
	f.Add([]byte{0xc0, 0x00, 0x00})
	f.Fuzz(func(t *testing.T, data []byte) {
		for _, signed := range []bool{false, true} {
			r := NewRunLengthIntegerReaderV2(bytes.NewReader(data), signed, false)
			for i := 0; i < 2000 && r.Next(); i++ {
				_ = r.Int()
				if r.Err() != nil {
					break
				}
			}
		}
	})
}
