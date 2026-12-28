package orc

import (
	"bytes"
	"fmt"
	"io"
	"sync"
)

type BufferedWriter struct {
	uncompressedBuffer *bytes.Buffer
	encodedBuffer      *bytes.Buffer
	codec              CompressionCodec
	chunkSize          int
	checkpoint         uint64
	written            uint64
	raw                bool
	sync.Mutex
}

// NewBufferedWriter returns a new BufferedWriter using the provided
// CompressionCodec.
func NewBufferedWriter(codec CompressionCodec) *BufferedWriter {
	if codec == nil {
		codec = CompressionNone{}
	}
	raw := false
	switch codec.(type) {
	case CompressionNone:
		raw = true
	}
	return &BufferedWriter{
		codec:              codec,
		uncompressedBuffer: &bytes.Buffer{},
		encodedBuffer:      &bytes.Buffer{},
		chunkSize:          int(DefaultCompressionChunkSize),
		raw:                raw,
	}
}

// WriteByte writes a byte to the underlying buffer.
// If the desired chunk size is reached, the buffer is compressed
func (b *BufferedWriter) WriteByte(c byte) error {
	b.Lock()
	defer b.Unlock()

	if b.raw {
		if err := b.encodedBuffer.WriteByte(c); err != nil {
			return err
		}
		b.written++
		return nil
	}
	if b.uncompressedBuffer.Len() == b.chunkSize {
		if err := b.spill(); err != nil {
			return err
		}
	}
	if err := b.uncompressedBuffer.WriteByte(c); err != nil {
		return err
	}
	return nil
}

// Write writes the provided byte slice to the underlying buffer.
// If the desired chunk size is reached, the buffer is compressed
func (b *BufferedWriter) Write(p []byte) (int, error) {
	b.Lock()
	defer b.Unlock()
	if b.raw {
		n, err := b.encodedBuffer.Write(p)
		b.written += uint64(n)
		return n, err
	}
	pos := 0
	l := len(p)
	for l != 0 {
		if b.uncompressedBuffer.Len() == b.chunkSize {
			if err := b.spill(); err != nil {
				return pos, err
			}
		}
		space := b.chunkSize - b.uncompressedBuffer.Len()
		n := l
		if n > space {
			n = space
		}
		w, err := b.uncompressedBuffer.Write(p[pos : pos+n])
		if err != nil {
			return pos, err
		}
		pos += w
		l -= w
	}
	return pos, nil
}

// WriteString writes a string to the underlying buffer without copying it into a byte slice first.
func (b *BufferedWriter) WriteString(s string) (int, error) {
	b.Lock()
	defer b.Unlock()
	if b.raw {
		n, err := b.encodedBuffer.WriteString(s)
		b.written += uint64(n)
		return n, err
	}
	pos := 0
	total := len(s)
	for pos < total {
		if b.uncompressedBuffer.Len() == b.chunkSize {
			if err := b.spill(); err != nil {
				return pos, err
			}
		}
		space := b.chunkSize - b.uncompressedBuffer.Len()
		n := total - pos
		if n > space {
			n = space
		}
		if _, err := b.uncompressedBuffer.WriteString(s[pos : pos+n]); err != nil {
			return pos, err
		}
		pos += n
	}
	return pos, nil
}

// spill to the encoder to handle the compression and update the number of
// written bytes to the encoded buffer
func (b *BufferedWriter) spill() error {
	if b.raw {
		return nil
	}
	if b.uncompressedBuffer.Len() == 0 {
		return nil
	}
	encoder := b.codec.Encoder(b.encodedBuffer)
	l := b.uncompressedBuffer.Len()
	n, err := io.Copy(encoder, b.uncompressedBuffer)
	if err != nil {
		return err
	}
	if int(n) != l {
		return fmt.Errorf("Expected to write %d bytes, wrote %d", l, n)
	}

	err = encoder.Close()
	if err != nil {
		return err
	}
	b.written += uint64(n)
	return nil
}

func (b *BufferedWriter) Positions() []uint64 {
	b.Lock()
	defer b.Unlock()

	//TODO: Do we still need the checkpoint?
	switch b.codec.(type) {
	case CompressionNone:
		checkpoint := b.checkpoint
		b.checkpoint = b.written
		return []uint64{checkpoint}
	default:
		//TODO: check if this is correct
		checkpoint := b.checkpoint
		b.checkpoint = b.written
		return []uint64{checkpoint}

		// return nil
	}
}

func (b *BufferedWriter) Flush() error {
	b.Lock()
	defer b.Unlock()

	return b.spill()
}

func (b *BufferedWriter) Read(p []byte) (int, error) {
	b.Lock()
	defer b.Unlock()

	return b.encodedBuffer.Read(p)
}

func (b *BufferedWriter) Len() int {
	b.Lock()
	defer b.Unlock()

	return b.encodedBuffer.Len() + b.uncompressedBuffer.Len()
}

// Close flushes any buffered bytes to the underlying writer.
func (b *BufferedWriter) Close() error {
	b.Lock()
	defer b.Unlock()

	return b.spill()
}

// Reset resets the underlying buffers.
func (b *BufferedWriter) Reset() {
	b.Lock()
	defer b.Unlock()

	b.encodedBuffer.Reset()
	b.uncompressedBuffer.Reset()
	b.written = 0
}
