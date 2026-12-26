package orc

import (
	"bytes"
	"errors"
	"io"
	"math/rand"
	"testing"

	"github.com/golang/snappy"
	"github.com/klauspost/compress/zstd"
	"github.com/pierrec/lz4/v4"
)

var (
	_ CompressionCodec = (*CompressionNone)(nil)
	_ CompressionCodec = (*CompressionSnappy)(nil)
	_ CompressionCodec = (*CompressionZlib)(nil)
	_ CompressionCodec = (*CompressionLz4)(nil)
	_ CompressionCodec = (*CompressionZstd)(nil)

	_ io.WriteCloser = (*CompressionNoneEncoder)(nil)
	_ io.WriteCloser = (*CompressionZlibEncoder)(nil)
	_ io.WriteCloser = (*blockEncoder)(nil)
)

func TestCompressionHeader(t *testing.T) {
	testcases := []struct {
		chunkSize  int
		isOriginal bool
		expected   []byte
		isError    bool
	}{
		{-1, false, []byte{}, true},
		{1 << 23, false, []byte{}, true},
		{9000000, false, []byte{}, true},
		{0, false, []byte{0x00, 0x00, 0x00}, false},
		{0, true, []byte{0x01, 0x00, 0x00}, false},
		{100000, false, []byte{0x40, 0x0d, 0x03}, false},
		{5, true, []byte{0x0b, 0x00, 0x00}, false},
		{maxChunkLength, false, []byte{0xfe, 0xff, 0xff}, false},
		{maxChunkLength, true, []byte{0xff, 0xff, 0xff}, false},
	}

	for _, v := range testcases {
		header, err := compressionHeader(v.chunkSize, v.isOriginal)
		if err != nil && !v.isError {
			t.Error(err)
			continue
		}
		if err == nil && v.isError {
			t.Errorf("On input: Length %d and isOriginal %t -> Expected an error, but got none.", v.chunkSize, v.isOriginal)
			continue
		}
		if !bytes.Equal(header, v.expected) {
			t.Errorf("On input: Length %d and isOriginal %t -> Expected header %x got %x", v.chunkSize, v.isOriginal, v.expected, header)
		}
		if !v.isError {
			gotLen, gotOrig, err := readCompressionHeader(bytes.NewReader(header))
			if err != nil {
				t.Errorf("readCompressionHeader(%x) unexpected error: %v", header, err)
				continue
			}
			if gotLen != v.chunkSize || gotOrig != v.isOriginal {
				t.Errorf("readCompressionHeader(%x) = (%d, %t), want (%d, %t)", header, gotLen, gotOrig, v.chunkSize, v.isOriginal)
			}
		}
	}

	if _, _, err := readCompressionHeader(bytes.NewReader(nil)); !errors.Is(err, io.EOF) {
		t.Errorf("empty header: got %v, want io.EOF", err)
	}
	if _, _, err := readCompressionHeader(bytes.NewReader([]byte{0x01, 0x02})); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Errorf("truncated header: got %v, want io.ErrUnexpectedEOF", err)
	}
}

func TestCompressionZlib(t *testing.T) {
	c := CompressionZlib{}

	buf := make([]byte, 1<<17)
	_, err := rand.Read(buf)
	if err != nil {
		t.Fatal(err)
	}

	w := &bytes.Buffer{}
	r := w

	enc := c.Encoder(w)
	dec := c.Decoder(r)

	n, err := enc.Write(buf)
	if err != nil {
		t.Fatal(err)
	}
	if n != len(buf) {
		t.Errorf("Buffer underflow. Expected to write %d, wrote %d", len(buf), n)
	}
	err = enc.Close()
	if err != nil {
		t.Fatal(err)
	}

	got, err := io.ReadAll(dec)
	if err != nil {
		t.Fatal(err)
	}

	if !bytes.Equal(buf, got) {
		t.Errorf("Input and output don't match")
	}
}

func TestBlockCodecs(t *testing.T) {
	codecs := []struct {
		name      string
		codec     CompressionCodec
		verifyRaw func(t *testing.T, payload, expected []byte)
	}{
		{
			name:  "Snappy",
			codec: CompressionSnappy{},
			verifyRaw: func(t *testing.T, payload, expected []byte) {
				got, err := snappy.Decode(nil, payload)
				if err != nil {
					t.Fatalf("raw snappy.Decode failed: %v", err)
				}
				if !bytes.Equal(got, expected) {
					t.Fatalf("raw snappy payload mismatch")
				}
			},
		},
		{
			name:  "LZ4",
			codec: CompressionLz4{},
			verifyRaw: func(t *testing.T, payload, expected []byte) {
				dst := make([]byte, len(expected))
				n, err := lz4.UncompressBlock(payload, dst)
				if err != nil {
					t.Fatalf("raw lz4.UncompressBlock failed: %v", err)
				}
				if !bytes.Equal(dst[:n], expected) {
					t.Fatalf("raw lz4 payload mismatch")
				}
			},
		},
		{
			name:  "Zstd",
			codec: CompressionZstd{},
			verifyRaw: func(t *testing.T, payload, expected []byte) {
				// RFC 8878 Zstd frame magic (little-endian 0xFD2FB528).
				zstdMagic := []byte{0x28, 0xb5, 0x2f, 0xfd}
				if !bytes.HasPrefix(payload, zstdMagic) {
					t.Fatalf("zstd payload missing RFC 8878 frame magic: got %x", payload[:min(4, len(payload))])
				}
				dec, err := zstd.NewReader(nil)
				if err != nil {
					t.Fatal(err)
				}
				defer dec.Close()
				got, err := dec.DecodeAll(payload, nil)
				if err != nil {
					t.Fatalf("zstd DecodeAll failed: %v", err)
				}
				if !bytes.Equal(got, expected) {
					t.Fatalf("raw zstd payload mismatch")
				}
			},
		},
	}

	rng := rand.New(rand.NewSource(42))
	compressible := bytes.Repeat([]byte("apache-orc-compatible-block-payload-0123456789\n"), 2000)
	incompressible := make([]byte, 32*1024)
	if _, err := rng.Read(incompressible); err != nil {
		t.Fatal(err)
	}
	multiChunk := make([]byte, int(DefaultCompressionChunkSize)*2+12345)
	for i := range multiChunk {
		multiChunk[i] = byte(i % 29)
	}

	for _, tc := range codecs {
		t.Run(tc.name, func(t *testing.T) {
			t.Run("compressible_wire_format", func(t *testing.T) {
				var buf bytes.Buffer
				enc := tc.codec.Encoder(&buf)
				if _, err := enc.Write(compressible); err != nil {
					t.Fatal(err)
				}
				if err := enc.Close(); err != nil {
					t.Fatal(err)
				}

				encoded := buf.Bytes()
				chunkLen, isOriginal, err := readCompressionHeader(bytes.NewReader(encoded))
				if err != nil {
					t.Fatal(err)
				}
				if isOriginal {
					t.Fatalf("expected compressed chunk (isOriginal=false), got isOriginal=true")
				}
				if chunkLen != len(encoded)-chunkHeaderSize {
					t.Fatalf("header length %d != remaining bytes %d", chunkLen, len(encoded)-chunkHeaderSize)
				}
				if chunkLen >= len(compressible) {
					t.Fatalf("expected compressed size < %d, got %d", len(compressible), chunkLen)
				}
				tc.verifyRaw(t, encoded[chunkHeaderSize:], compressible)

				got, err := io.ReadAll(tc.codec.Decoder(bytes.NewReader(encoded)))
				if err != nil {
					t.Fatal(err)
				}
				if !bytes.Equal(got, compressible) {
					t.Fatalf("roundtrip mismatch")
				}
			})

			t.Run("incompressible_fallback_original", func(t *testing.T) {
				var buf bytes.Buffer
				enc := tc.codec.Encoder(&buf)
				if _, err := enc.Write(incompressible); err != nil {
					t.Fatal(err)
				}
				if err := enc.Close(); err != nil {
					t.Fatal(err)
				}

				encoded := buf.Bytes()
				chunkLen, isOriginal, err := readCompressionHeader(bytes.NewReader(encoded))
				if err != nil {
					t.Fatal(err)
				}
				if !isOriginal {
					t.Fatalf("expected original fallback (isOriginal=true) for random data")
				}
				if chunkLen != len(incompressible) {
					t.Fatalf("expected chunkLen %d, got %d", len(incompressible), chunkLen)
				}
				if !bytes.Equal(encoded[chunkHeaderSize:], incompressible) {
					t.Fatalf("original chunk payload mismatch")
				}

				got, err := io.ReadAll(tc.codec.Decoder(bytes.NewReader(encoded)))
				if err != nil {
					t.Fatal(err)
				}
				if !bytes.Equal(got, incompressible) {
					t.Fatalf("roundtrip mismatch")
				}
			})

			t.Run("multi_chunk", func(t *testing.T) {
				var buf bytes.Buffer
				enc := tc.codec.Encoder(&buf)
				if _, err := enc.Write(multiChunk); err != nil {
					t.Fatal(err)
				}
				if err := enc.Close(); err != nil {
					t.Fatal(err)
				}

				// Verify multiple chunks were produced and each chunk respects DefaultCompressionChunkSize.
				r := bytes.NewReader(buf.Bytes())
				chunks := 0
				for r.Len() > 0 {
					chunkLen, _, err := readCompressionHeader(r)
					if err != nil {
						t.Fatal(err)
					}
					if chunkLen > int(DefaultCompressionChunkSize) {
						t.Fatalf("chunk %d length %d exceeds DefaultCompressionChunkSize", chunks, chunkLen)
					}
					if _, err := io.CopyN(io.Discard, r, int64(chunkLen)); err != nil {
						t.Fatal(err)
					}
					chunks++
				}
				if chunks != 3 {
					t.Fatalf("expected 3 chunks, got %d", chunks)
				}

				got, err := io.ReadAll(tc.codec.Decoder(bytes.NewReader(buf.Bytes())))
				if err != nil {
					t.Fatal(err)
				}
				if !bytes.Equal(got, multiChunk) {
					t.Fatalf("multi-chunk roundtrip mismatch")
				}
			})

			t.Run("empty_stream", func(t *testing.T) {
				var buf bytes.Buffer
				enc := tc.codec.Encoder(&buf)
				if err := enc.Close(); err != nil {
					t.Fatal(err)
				}
				if buf.Len() != 0 {
					t.Fatalf("expected empty output for empty stream, got %d bytes", buf.Len())
				}
				got, err := io.ReadAll(tc.codec.Decoder(bytes.NewReader(buf.Bytes())))
				if err != nil {
					t.Fatal(err)
				}
				if len(got) != 0 {
					t.Fatalf("expected 0 decoded bytes, got %d", len(got))
				}
			})

			t.Run("truncated_payload", func(t *testing.T) {
				var buf bytes.Buffer
				enc := tc.codec.Encoder(&buf)
				if _, err := enc.Write(compressible[:1024]); err != nil {
					t.Fatal(err)
				}
				if err := enc.Close(); err != nil {
					t.Fatal(err)
				}
				truncated := buf.Bytes()[:buf.Len()-1]
				if _, err := io.ReadAll(tc.codec.Decoder(bytes.NewReader(truncated))); !errors.Is(err, io.ErrUnexpectedEOF) {
					t.Fatalf("expected io.ErrUnexpectedEOF for truncated chunk, got %v", err)
				}
			})
		})
	}
}
