package orc

import (
	"bytes"
	"compress/flate"
	"errors"
	"fmt"
	"io"
	"runtime"
	"sync"

	"github.com/golang/snappy"
	"github.com/klauspost/compress/zstd"
	"github.com/pierrec/lz4/v4"
)

const (
	chunkHeaderSize = 3
	// ORC 3-byte chunk header packs 1 bit isOriginal + 23 bit unsigned length.
	maxChunkLength = (1 << 23) - 1
)

// CompressionCodec is an interface that provides methods for creating
// an Encoder or Decoder of the CompressionCodec implementation.
type CompressionCodec interface {
	Encoder(w io.Writer) io.WriteCloser
	Decoder(r io.Reader) io.Reader
}

// CompressionNone is a CompressionCodec that implements no compression.
type CompressionNone struct{}

// Encoder implements the CompressionCodec interface.
func (c CompressionNone) Encoder(w io.Writer) io.WriteCloser {
	return &CompressionNoneEncoder{w}
}

// Decoder implements the CompressionCodec interface.
func (c CompressionNone) Decoder(r io.Reader) io.Reader {
	return r
}

type CompressionNoneEncoder struct {
	w io.Writer
}

func (c CompressionNoneEncoder) Write(p []byte) (int, error) {
	return c.w.Write(p)
}

func (c CompressionNoneEncoder) Close() error {
	return nil
}

func (c CompressionNoneEncoder) Flush() error {
	return nil
}

type CompressionZlib struct {
	Level    int
	Strategy int
}

// Encoder implements the CompressionCodec interface. This is currently not implemented.
func (c CompressionZlib) Encoder(w io.Writer) io.WriteCloser {
	return &CompressionZlibEncoder{destination: w, Level: c.Level}
}

// Decoder implements the CompressionCodec interface.
func (c CompressionZlib) Decoder(r io.Reader) io.Reader {
	return &CompressionZlibDecoder{source: r}
}

// CompressionZlibDecoder implements the CompressionCodec for Zlib compression.
type CompressionZlibDecoder struct {
	source      io.Reader
	decoded     io.Reader
	flateReader io.ReadCloser
	isOriginal  bool
	chunkLength int
	chunkRead   int
	remaining   int64
}

func (c *CompressionZlibDecoder) readHeader() error {
	chunkLength, isOriginal, err := readCompressionHeader(c.source)
	if err != nil {
		return err
	}
	if chunkLength > maxChunkLength {
		return ErrCorrupt
	}
	c.isOriginal = isOriginal
	c.chunkLength = chunkLength
	c.chunkRead = 0
	if !c.isOriginal {
		limited := io.LimitReader(c.source, int64(c.chunkLength))
		if c.flateReader == nil {
			c.flateReader = flate.NewReader(limited)
		} else if resetter, ok := c.flateReader.(flate.Resetter); ok {
			if err := resetter.Reset(limited, nil); err != nil {
				return err
			}
		} else {
			c.flateReader = flate.NewReader(limited)
		}
		c.decoded = c.flateReader
	} else {
		c.decoded = io.LimitReader(c.source, int64(c.chunkLength))
	}
	return nil
}

func (c *CompressionZlibDecoder) Read(p []byte) (int, error) {
	for {
		if c.decoded == nil {
			if err := c.readHeader(); err != nil {
				return 0, err
			}
		}
		n, err := c.decoded.Read(p)
		c.chunkRead += n
		if c.chunkRead > maxChunkLength {
			return 0, fmt.Errorf("decompressed chunk exceeds limit of %d bytes", maxChunkLength)
		}
		if err == io.EOF {
			c.decoded = nil
			if n > 0 {
				return n, nil
			}
			continue
		}
		return n, err
	}
}

var flateWriterPools sync.Map // map[int]*sync.Pool

func getFlateWriter(level int) (*flate.Writer, error) {
	poolAny, ok := flateWriterPools.Load(level)
	if !ok {
		w, err := flate.NewWriter(io.Discard, level)
		if err != nil {
			return nil, err
		}
		pool := &sync.Pool{New: func() any {
			nw, err := flate.NewWriter(io.Discard, level)
			if err != nil {
				return nil
			}
			return nw
		}}
		actual, loaded := flateWriterPools.LoadOrStore(level, pool)
		if !loaded {
			return w, nil
		}
		pool = actual.(*sync.Pool)
		pool.Put(w)
		poolAny = pool
	}
	v := poolAny.(*sync.Pool).Get()
	if v == nil {
		return nil, fmt.Errorf("invalid compression level %d", level)
	}
	return v.(*flate.Writer), nil
}

// CompressionZlibEncoder implements the CompressionCodec for Zlib compression.
type CompressionZlibEncoder struct {
	Level            int
	destination      io.Writer
	w                *flate.Writer
	started          bool
	compressedBuffer bytes.Buffer
	rawBuffer        bytes.Buffer
}

func (c *CompressionZlibEncoder) Write(p []byte) (int, error) {
	if c.w == nil {
		w, err := getFlateWriter(c.Level)
		if err != nil {
			return 0, err
		}
		c.w = w
	}
	if !c.started {
		c.compressedBuffer.Reset()
		c.rawBuffer.Reset()
		c.w.Reset(&c.compressedBuffer)
		c.started = true
	}

	n, err := c.rawBuffer.Write(p)
	if err != nil {
		return 0, err
	}
	if n != len(p) {
		return 0, fmt.Errorf("Expected to write %d bytes, wrote %d", len(p), n)
	}

	n, err = c.w.Write(p)
	return n, err
}

func (c *CompressionZlibEncoder) Close() error {
	return c.flush()
}

func (c *CompressionZlibEncoder) releaseWriter() {
	if c.w != nil {
		if poolAny, ok := flateWriterPools.Load(c.Level); ok {
			poolAny.(*sync.Pool).Put(c.w)
		}
		c.w = nil
	}
}

func (c *CompressionZlibEncoder) flush() error {
	if !c.started {
		return nil
	}
	defer func() {
		c.started = false
		c.releaseWriter()
		c.rawBuffer.Reset()
		c.compressedBuffer.Reset()
	}()

	if err := c.w.Close(); err != nil {
		return err
	}

	var header []byte
	var payload io.Reader
	var expected int
	if c.compressedBuffer.Len() < c.rawBuffer.Len() {
		header, _ = compressionHeader(c.compressedBuffer.Len(), false)
		payload = &c.compressedBuffer
		expected = c.compressedBuffer.Len()
	} else {
		header, _ = compressionHeader(c.rawBuffer.Len(), true)
		payload = &c.rawBuffer
		expected = c.rawBuffer.Len()
	}
	n, err := c.destination.Write(header)
	if err != nil {
		return err
	}
	if n != len(header) {
		return fmt.Errorf("Expected to write %d bytes, wrote %d", len(header), n)
	}
	nWritten, err := io.Copy(c.destination, payload)
	if err != nil {
		return err
	}
	if int(nWritten) != expected {
		return fmt.Errorf("Expected to write %d bytes, wrote %d", expected, nWritten)
	}
	return nil
}

// blockEncoder frames a raw block compression codec into ORC 3-byte chunk headers.
type blockEncoder struct {
	dst       io.Writer
	chunkSize int
	buf       bytes.Buffer
	compress  func([]byte) ([]byte, error)
}

func newBlockEncoder(dst io.Writer, chunkSize int, compress func([]byte) ([]byte, error)) *blockEncoder {
	if chunkSize <= 0 {
		chunkSize = int(DefaultCompressionChunkSize)
	}
	if chunkSize > maxChunkLength {
		chunkSize = maxChunkLength
	}
	return &blockEncoder{
		dst:       dst,
		chunkSize: chunkSize,
		compress:  compress,
	}
}

func (e *blockEncoder) Write(p []byte) (int, error) {
	n, err := e.buf.Write(p)
	if err != nil {
		return n, err
	}
	for e.buf.Len() >= e.chunkSize {
		if err := e.writeChunk(e.buf.Next(e.chunkSize)); err != nil {
			return n, err
		}
	}
	return n, nil
}

func (e *blockEncoder) Flush() error {
	for e.buf.Len() > 0 {
		size := e.buf.Len()
		if size > e.chunkSize {
			size = e.chunkSize
		}
		if err := e.writeChunk(e.buf.Next(size)); err != nil {
			return err
		}
	}
	return nil
}

func (e *blockEncoder) Close() error {
	return e.Flush()
}

func (e *blockEncoder) writeChunk(raw []byte) error {
	compressed, err := e.compress(raw)
	if err != nil {
		return err
	}
	// Per ORC spec, store the original uncompressed block when compression does not shrink it.
	payload := raw
	isOriginal := true
	if len(compressed) > 0 && len(compressed) < len(raw) {
		payload = compressed
		isOriginal = false
	}
	header, err := compressionHeader(len(payload), isOriginal)
	if err != nil {
		return err
	}
	if _, err := e.dst.Write(header); err != nil {
		return err
	}
	_, err = e.dst.Write(payload)
	return err
}

// blockDecoder reads ORC 3-byte chunk headers and decompresses each block.
type blockDecoder struct {
	src        io.Reader
	cur        []byte
	rawBuf     []byte
	scratch    []byte
	decompress func(src, dst []byte) ([]byte, error)
}

func (d *blockDecoder) Read(p []byte) (int, error) {
	for len(d.cur) == 0 {
		chunkLen, isOriginal, err := readCompressionHeader(d.src)
		if err != nil {
			return 0, err
		}
		if cap(d.rawBuf) < chunkLen {
			d.rawBuf = make([]byte, chunkLen)
		}
		raw := d.rawBuf[:chunkLen]
		if _, err := io.ReadFull(d.src, raw); err != nil {
			return 0, err
		}
		if isOriginal {
			d.cur = raw
			continue
		}
		decoded, err := d.decompress(raw, d.scratch[:cap(d.scratch)])
		if err != nil {
			return 0, err
		}
		if len(decoded) > maxChunkLength {
			return 0, fmt.Errorf("decompressed chunk exceeds limit of %d bytes", maxChunkLength)
		}
		if cap(decoded) > cap(d.scratch) {
			d.scratch = decoded[:cap(decoded)]
		}
		d.cur = decoded
	}
	n := copy(p, d.cur)
	d.cur = d.cur[n:]
	return n, nil
}

// CompressionSnappy implements the CompressionCodec for raw block Snappy compression.
type CompressionSnappy struct {
	BlockSize int
}

// Encoder implements the CompressionCodec interface.
func (c CompressionSnappy) Encoder(w io.Writer) io.WriteCloser {
	return newBlockEncoder(w, c.BlockSize, func(src []byte) ([]byte, error) {
		return snappy.Encode(nil, src), nil
	})
}

// Decoder implements the CompressionCodec interface.
func (c CompressionSnappy) Decoder(r io.Reader) io.Reader {
	return &blockDecoder{
		src: r,
		decompress: func(src, dst []byte) ([]byte, error) {
			return snappy.Decode(dst, src)
		},
	}
}

// CompressionLz4 implements the CompressionCodec for raw block LZ4 compression.
type CompressionLz4 struct {
	BlockSize int
}

// Encoder implements the CompressionCodec interface.
func (c CompressionLz4) Encoder(w io.Writer) io.WriteCloser {
	var comp lz4.Compressor
	return newBlockEncoder(w, c.BlockSize, func(src []byte) ([]byte, error) {
		dst := make([]byte, lz4.CompressBlockBound(len(src)))
		n, err := comp.CompressBlock(src, dst)
		if err != nil {
			return nil, err
		}
		return dst[:n], nil
	})
}

// Decoder implements the CompressionCodec interface.
func (c CompressionLz4) Decoder(r io.Reader) io.Reader {
	initSize := c.BlockSize
	if initSize <= 0 {
		initSize = int(DefaultCompressionChunkSize)
	}
	if initSize > maxChunkLength {
		initSize = maxChunkLength
	}
	return &blockDecoder{
		src: r,
		decompress: func(src, dst []byte) ([]byte, error) {
			// Raw LZ4 blocks do not store uncompressed length; size dst from PostScript blockSize
			// and grow up to maxChunkLength if a chunk exceeds the initial buffer.
			for size := initSize; ; {
				if cap(dst) < size {
					dst = make([]byte, size)
				} else {
					dst = dst[:size]
				}
				n, err := lz4.UncompressBlock(src, dst)
				if err == nil {
					return dst[:n], nil
				}
				if !errors.Is(err, lz4.ErrInvalidSourceShortBuffer) || size >= maxChunkLength {
					return nil, err
				}
				size *= 2
				if size > maxChunkLength {
					size = maxChunkLength
				}
			}
		},
	}
}

// CompressionZstd implements the CompressionCodec for Zstd frame-per-chunk compression.
type CompressionZstd struct {
	Level     zstd.EncoderLevel
	BlockSize int
	// Concurrency sets the number of reusable zstd encoder/decoder states.
	// Zero uses runtime.GOMAXPROCS(0).
	Concurrency int
}

type zstdEncoderKey struct {
	level       zstd.EncoderLevel
	concurrency int
}

var (
	zstdEncoders sync.Map // map[zstdEncoderKey]*zstd.Encoder
	zstdDecoders sync.Map // map[int]*zstd.Decoder
)

func normalizeZstdConcurrency(n int) int {
	if n <= 0 {
		return runtime.GOMAXPROCS(0)
	}
	return n
}

func getZstdEncoder(level zstd.EncoderLevel, concurrency int) (*zstd.Encoder, error) {
	if level == 0 {
		level = zstd.SpeedDefault
	}
	concurrency = normalizeZstdConcurrency(concurrency)
	key := zstdEncoderKey{level: level, concurrency: concurrency}
	if enc, ok := zstdEncoders.Load(key); ok {
		return enc.(*zstd.Encoder), nil
	}
	enc, err := zstd.NewWriter(nil, zstd.WithEncoderLevel(level), zstd.WithEncoderConcurrency(concurrency))
	if err != nil {
		return nil, err
	}
	actual, loaded := zstdEncoders.LoadOrStore(key, enc)
	if loaded {
		_ = enc.Close()
	}
	return actual.(*zstd.Encoder), nil
}

func getZstdDecoder(concurrency int) (*zstd.Decoder, error) {
	concurrency = normalizeZstdConcurrency(concurrency)
	if dec, ok := zstdDecoders.Load(concurrency); ok {
		return dec.(*zstd.Decoder), nil
	}
	dec, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(concurrency), zstd.WithDecoderMaxMemory(64<<20))
	if err != nil {
		return nil, err
	}
	actual, loaded := zstdDecoders.LoadOrStore(concurrency, dec)
	if loaded {
		dec.Close()
	}
	return actual.(*zstd.Decoder), nil
}

// Encoder implements the CompressionCodec interface.
func (c CompressionZstd) Encoder(w io.Writer) io.WriteCloser {
	return newBlockEncoder(w, c.BlockSize, func(src []byte) ([]byte, error) {
		enc, err := getZstdEncoder(c.Level, c.Concurrency)
		if err != nil {
			return nil, err
		}
		return enc.EncodeAll(src, make([]byte, 0, len(src))), nil
	})
}

// Decoder implements the CompressionCodec interface.
func (c CompressionZstd) Decoder(r io.Reader) io.Reader {
	return &blockDecoder{
		src: r,
		decompress: func(src, dst []byte) ([]byte, error) {
			dec, err := getZstdDecoder(c.Concurrency)
			if err != nil {
				return nil, err
			}
			return dec.DecodeAll(src, dst[:0])
		},
	}
}

func compressionHeader(chunkLength int, isOriginal bool) ([]byte, error) {
	if chunkLength < 0 || chunkLength > maxChunkLength {
		return []byte{}, fmt.Errorf("Maximum chunk length is %d bytes, got %d bytes", maxChunkLength, chunkLength)
	}
	header := uint32(chunkLength) << 1
	if isOriginal {
		header |= 1
	}
	return []byte{byte(header), byte(header >> 8), byte(header >> 16)}, nil
}

func readCompressionHeader(r io.Reader) (chunkLength int, isOriginal bool, err error) {
	var header [chunkHeaderSize]byte
	if _, err = io.ReadFull(r, header[:]); err != nil {
		return 0, false, err
	}
	v := uint32(header[0]) | uint32(header[1])<<8 | uint32(header[2])<<16
	return int(v >> 1), (v & 1) == 1, nil
}
