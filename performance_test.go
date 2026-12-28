package orc

import (
	"bytes"
	"fmt"
	"io"
	"testing"

	"github.com/wgzhao/orc-go/proto"
)

func TestBufferedWriterNoneDirect(t *testing.T) {
	b := NewBufferedWriter(CompressionNone{})
	data := []byte("hello world")
	if _, err := b.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := b.WriteByte('!'); err != nil {
		t.Fatal(err)
	}
	if got, want := b.Len(), len(data)+1; got != want {
		t.Fatalf("Len() = %d, want %d", got, want)
	}
	if err := b.Flush(); err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(b)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, append(append([]byte(nil), data...), '!')) {
		t.Fatalf("got %q", got)
	}
}

func TestBufferedWriterNilCodec(t *testing.T) {
	b := NewBufferedWriter(nil)
	if _, err := b.Write([]byte("abc")); err != nil {
		t.Fatal(err)
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(b)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "abc" {
		t.Fatalf("got %q, want abc", got)
	}
}

func TestBufferedWriterWriteStringAcrossChunks(t *testing.T) {
	for _, codec := range []CompressionCodec{CompressionNone{}, CompressionZlib{}, CompressionSnappy{}, CompressionZstd{}} {
		t.Run(fmt.Sprintf("%T", codec), func(t *testing.T) {
			b := NewBufferedWriter(codec)
			var want bytes.Buffer
			for i := 0; i < 500; i++ {
				s := fmt.Sprintf("row-%05d-%s", i, bytes.Repeat([]byte("x"), i%50))
				if _, err := b.WriteString(s); err != nil {
					t.Fatal(err)
				}
				want.WriteString(s)
			}
			if err := b.Close(); err != nil {
				t.Fatal(err)
			}
			dec := codec.Decoder(b)
			got, err := io.ReadAll(dec)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got, want.Bytes()) {
				t.Fatalf("decoded %d bytes, want %d", len(got), want.Len())
			}
		})
	}
}

func TestStringTreeWriterEarlyDirectSwitch(t *testing.T) {
	schema, err := ParseSchema("struct<s:string>")
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	w, err := NewWriter(&buf, SetSchema(schema), SetCompression(CompressionSnappy{}))
	if err != nil {
		t.Fatal(err)
	}
	const rows = 3000
	for i := 0; i < rows; i++ {
		if err := w.Write(fmt.Sprintf("unique-string-%06d", i)); err != nil {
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
	stripe, err := r.getStripe(0, 0, 1)
	if err != nil {
		t.Fatal(err)
	}
	enc, err := stripe.getColumn(1)
	if err != nil {
		t.Fatal(err)
	}
	if enc.GetKind() != proto.ColumnEncoding_DIRECT_V2 {
		t.Fatalf("high-cardinality encoding = %s, want DIRECT_V2", enc.GetKind())
	}
	c := r.Select("s")
	idx := 0
	for c.Stripes() {
		for c.Next() {
			want := fmt.Sprintf("unique-string-%06d", idx)
			if got := c.Row()[0]; got != want {
				t.Fatalf("row %d = %v, want %s", idx, got, want)
			}
			idx++
		}
	}
	if err := c.Err(); err != nil {
		t.Fatal(err)
	}
	if idx != rows {
		t.Fatalf("got %d rows, want %d", idx, rows)
	}
}

func TestStringTreeWriterDictionaryEncodingPreserved(t *testing.T) {
	schema, err := ParseSchema("struct<s:string>")
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	w, err := NewWriter(&buf, SetSchema(schema), SetCompression(CompressionNone{}))
	if err != nil {
		t.Fatal(err)
	}
	const rows = 3000
	for i := 0; i < rows; i++ {
		if err := w.Write(fmt.Sprintf("cat-%d", i%5)); err != nil {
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
	stripe, err := r.getStripe(0, 0, 1)
	if err != nil {
		t.Fatal(err)
	}
	enc, err := stripe.getColumn(1)
	if err != nil {
		t.Fatal(err)
	}
	if enc.GetKind() != proto.ColumnEncoding_DICTIONARY_V2 {
		t.Fatalf("low-cardinality encoding = %s, want DICTIONARY_V2", enc.GetKind())
	}
	c := r.Select("s")
	idx := 0
	for c.Stripes() {
		for c.Next() {
			want := fmt.Sprintf("cat-%d", idx%5)
			if got := c.Row()[0]; got != want {
				t.Fatalf("row %d = %v, want %s", idx, got, want)
			}
			idx++
		}
	}
	if err := c.Err(); err != nil {
		t.Fatal(err)
	}
	if idx != rows {
		t.Fatalf("got %d rows, want %d", idx, rows)
	}
}

func TestZlibMultiChunkRoundTrip(t *testing.T) {
	schema, err := ParseSchema("struct<i:int>")
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	w, err := NewWriter(&buf, SetSchema(schema), SetCompression(CompressionZlib{}))
	if err != nil {
		t.Fatal(err)
	}
	const rows = 300000
	for i := 0; i < rows; i++ {
		if err := w.Write(int64((i * 2654435761) % 1000003)); err != nil {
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
	c := r.Select("i")
	idx := 0
	for c.Stripes() {
		for c.Next() {
			if want := int64((idx * 2654435761) % 1000003); c.Row()[0] != want {
				t.Fatalf("row %d = %v, want %d", idx, c.Row()[0], want)
			}
			idx++
		}
	}
	if err := c.Err(); err != nil {
		t.Fatal(err)
	}
	if idx != rows {
		t.Fatalf("got %d rows, want %d", idx, rows)
	}
}

func BenchmarkBufferedWriterNone(b *testing.B) {
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		bw := NewBufferedWriter(CompressionNone{})
		for j := 0; j < 2000; j++ {
			_ = bw.WriteByte(byte(j))
		}
		bw.Reset()
	}
}

func TestDefaultStripeTargetSizeMatchesHive(t *testing.T) {
	const want = 64 * 1024 * 1024
	if DefaultStripeTargetSize != want {
		t.Fatalf("DefaultStripeTargetSize = %d, want %d", DefaultStripeTargetSize, want)
	}
	schema, err := ParseSchema("struct<i:int>")
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	w, err := NewWriter(&buf, SetSchema(schema), SetCompression(CompressionSnappy{}))
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if w.stripeTargetSize != want {
		t.Fatalf("NewWriter stripeTargetSize = %d, want %d", w.stripeTargetSize, want)
	}
}
