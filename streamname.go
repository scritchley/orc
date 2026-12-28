package orc

import (
	"fmt"
	"io"
	"sort"

	"github.com/wgzhao/orc-go/proto"
)

type streamMap map[streamName]io.Reader

func (s streamMap) reset() {
	for k := range s {
		delete(s, k)
	}
}

func (s streamMap) set(name streamName, buf io.Reader) {
	s[name] = buf
}

func (s streamMap) get(name streamName) io.Reader {
	if b, ok := s[name]; ok {
		return b
	}
	return nil
}

type streamName struct {
	columnID int
	kind     proto.Stream_Kind
}

func (s streamName) String() string {
	return fmt.Sprintf("col:%v kind:%s", s.columnID, s.kind)
}

type streamWriterMap map[streamName]*BufferedWriter

func (s streamWriterMap) reset() {
	for k := range s {
		delete(s, k)
	}
}

func (s streamWriterMap) create(codec CompressionCodec, name streamName) *BufferedWriter {
	stream := NewBufferedWriter(codec)
	s[name] = stream
	return stream
}

func (s streamWriterMap) size() int64 {
	var total int64
	for i := range s {
		total += int64(s[i].Len())
	}
	return total
}

// Stream is an individual stream for the TreeWriter.
type Stream struct {
	kind   *proto.Stream_Kind
	buffer *BufferedWriter
}

func (s Stream) Positions() []uint64 {
	return s.buffer.Positions()
}

type writerMap map[int]TreeWriter

func (w writerMap) sortedIDs() []int {
	ids := make([]int, 0, len(w))
	for id := range w {
		ids = append(ids, id)
	}
	sort.Ints(ids)
	return ids
}

func (w writerMap) forEach(fn func(i int, t TreeWriter) error) error {
	for _, id := range w.sortedIDs() {
		if err := fn(id, w[id]); err != nil {
			return err
		}
	}
	return nil
}

type bufferedSizeProvider interface {
	bufferedSize() int64
}

func (w writerMap) size() int64 {
	var size int64
	for _, treeWriter := range w {
		for _, stream := range treeWriter.Streams() {
			size += int64(stream.buffer.Len())
		}
		if provider, ok := treeWriter.(bufferedSizeProvider); ok {
			size += provider.bufferedSize()
		}
	}
	return size
}

func (w writerMap) add(id int, t TreeWriter) {
	w[id] = t
}

func (w writerMap) encodings() []*proto.ColumnEncoding {
	ids := w.sortedIDs()
	encodings := make([]*proto.ColumnEncoding, len(ids))
	for i, id := range ids {
		encodings[i] = w[id].Encoding()
	}
	return encodings
}
