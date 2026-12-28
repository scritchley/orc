package orc

import (
	"bytes"
	"errors"
	"fmt"
	"io"

	gproto "google.golang.org/protobuf/proto"

	"github.com/wgzhao/orc-go/proto"
)

var (
	errNoPostScript = errors.New("postscript is nil")
	errNoFooter     = errors.New("footer is nil")
	errNoTypes      = errors.New("no types")
)

const (
	maxPostScriptSize = 256
	// maxMetadataSize bounds decompressed metadata, footer and stripe footer sizes.
	maxMetadataSize = 64 << 20
	// maxStripeStreamSize bounds the decompressed size of a single stripe stream.
	maxStripeStreamSize = 512 << 20
	maxSchemaDepth      = 64
)

type SizedReaderAt interface {
	io.ReaderAt
	Size() int64
}

type Reader struct {
	r                        SizedReaderAt
	closer                   io.Closer
	postScript               *proto.PostScript
	footer                   *proto.Footer
	metadata                 *proto.Metadata
	currentStripeOffset      int
	currentStripeInformation *proto.StripeInformation
	schema                   *TypeDescription
}

func NewReader(r SizedReaderAt) (*Reader, error) {
	reader := &Reader{
		r: r,
	}
	err := reader.extractMetaInfoFromFooter()
	if err != nil {
		return nil, err
	}
	return reader, nil
}

func (r *Reader) getCodec() (CompressionCodec, error) {
	if r.postScript == nil {
		return nil, errNoPostScript
	}
	blockSize := int(r.postScript.GetCompressionBlockSize())
	compressionKind := r.postScript.GetCompression()
	switch compressionKind {
	case proto.CompressionKind_NONE:
		return CompressionNone{}, nil
	case proto.CompressionKind_ZLIB:
		return CompressionZlib{}, nil
	case proto.CompressionKind_SNAPPY:
		return CompressionSnappy{}, nil
	case proto.CompressionKind_LZ4:
		return CompressionLz4{BlockSize: blockSize}, nil
	case proto.CompressionKind_ZSTD:
		return CompressionZstd{}, nil
	default:
		return nil, fmt.Errorf("unsupported compression kind %s", compressionKind)
	}
}

func (r *Reader) Schema() *TypeDescription {
	return r.schema
}

func (r *Reader) Metadata() *proto.Metadata {
	return r.metadata
}

// PostScript returns the decoded ORC PostScript metadata.
func (r *Reader) PostScript() *proto.PostScript {
	return r.postScript
}

// Footer returns the decoded ORC Footer metadata.
func (r *Reader) Footer() *proto.Footer {
	return r.footer
}

// FileSize returns the total size of the underlying ORC file in bytes.
func (r *Reader) FileSize() int64 {
	if r.r == nil {
		return 0
	}
	return r.r.Size()
}

// StripeFooter reads and decodes the StripeFooter for the given stripe index
// without decoding any column data streams.
func (r *Reader) StripeFooter(stripeNum int) (*proto.StripeFooter, error) {
	stripes, err := r.getStripes()
	if err != nil {
		return nil, err
	}
	if stripeNum < 0 || stripeNum >= len(stripes) {
		return nil, fmt.Errorf("stripe index %d out of range [0,%d)", stripeNum, len(stripes))
	}
	s := stripes[stripeNum]
	fileSize := r.r.Size()
	offset64 := s.GetOffset()
	if offset64 > uint64(fileSize) {
		return nil, fmt.Errorf("invalid stripe offset %d for file size %d", offset64, fileSize)
	}
	stripeOffset := int64(offset64)
	indexLen64 := s.GetIndexLength()
	dataLen64 := s.GetDataLength()
	if indexLen64 > uint64(fileSize-stripeOffset) || dataLen64 > uint64(fileSize-stripeOffset)-indexLen64 {
		return nil, fmt.Errorf("invalid stripe data lengths")
	}
	stripeFooterOffset := stripeOffset + int64(indexLen64) + int64(dataLen64)
	footerLen64 := s.GetFooterLength()
	if footerLen64 > uint64(fileSize-stripeFooterOffset) || footerLen64 > maxMetadataSize {
		return nil, fmt.Errorf("invalid stripe footer length %d", footerLen64)
	}
	stripeFooterReader := io.NewSectionReader(r.r, stripeFooterOffset, int64(footerLen64))
	codec, err := r.getCodec()
	if err != nil {
		return nil, err
	}
	decoded, err := readAllLimited(codec.Decoder(stripeFooterReader), maxMetadataSize)
	if err != nil {
		return nil, err
	}
	sf := &proto.StripeFooter{}
	if err := gproto.Unmarshal(decoded, sf); err != nil {
		return nil, err
	}
	return sf, nil
}

func readAllLimited(r io.Reader, max int64) ([]byte, error) {
	b, err := io.ReadAll(io.LimitReader(r, max+1))
	if err != nil {
		return nil, err
	}
	if int64(len(b)) > max {
		return nil, fmt.Errorf("decompressed data exceeds limit of %d bytes", max)
	}
	return b, nil
}

type limitedStreamReader struct {
	r         io.Reader
	remaining int64
}

func (l *limitedStreamReader) Read(p []byte) (int, error) {
	if l.remaining <= 0 {
		var probe [1]byte
		n, err := l.r.Read(probe[:])
		if n > 0 {
			return 0, fmt.Errorf("decompressed stream exceeds limit of %d bytes", int64(maxStripeStreamSize))
		}
		return 0, err
	}
	if int64(len(p)) > l.remaining {
		p = p[:l.remaining]
	}
	n, err := l.r.Read(p)
	l.remaining -= int64(n)
	return n, err
}

func (r *Reader) extractMetaInfoFromFooter() error {
	size := r.r.Size()
	if size < int64(len(magic)+1) {
		return fmt.Errorf("invalid ORC file: size %d is too small", size)
	}
	var header [3]byte
	if _, err := r.r.ReadAt(header[:], 0); err != nil {
		return err
	}
	if string(header[:]) != magic {
		return fmt.Errorf("invalid ORC file magic: %q", header[:])
	}

	psPlusByte := int64(maxPostScriptSize + 1)
	if psPlusByte > size {
		psPlusByte = size
	}

	// Read the last 256 bytes into buffer to get postscript
	postScriptBytes := make([]byte, psPlusByte)
	sr := io.NewSectionReader(r.r, size-psPlusByte, psPlusByte)
	if _, err := io.ReadFull(sr, postScriptBytes); err != nil {
		return err
	}
	psLen := int(postScriptBytes[len(postScriptBytes)-1])
	if psLen == 0 || psLen > len(postScriptBytes)-1 {
		return fmt.Errorf("invalid postscript length %d", psLen)
	}
	psOffset := len(postScriptBytes) - 1 - psLen
	r.postScript = &proto.PostScript{}
	if err := gproto.Unmarshal(postScriptBytes[psOffset:psOffset+psLen], r.postScript); err != nil {
		return err
	}
	if r.postScript.GetMagic() != magic {
		return fmt.Errorf("invalid postscript magic: %q", r.postScript.GetMagic())
	}

	psEnd := size - int64(psLen) - 1
	footerLength64 := r.postScript.GetFooterLength()
	if footerLength64 > uint64(psEnd) || footerLength64 > maxMetadataSize {
		return fmt.Errorf("invalid footer length %d", footerLength64)
	}
	footerLength := int64(footerLength64)
	footerOffset := psEnd - footerLength

	metadataLength64 := r.postScript.GetMetadataLength()
	if metadataLength64 > uint64(footerOffset) || metadataLength64 > maxMetadataSize {
		return fmt.Errorf("invalid metadata length %d", metadataLength64)
	}
	metadataLength := int64(metadataLength64)
	metadataOffset := footerOffset - metadataLength

	metadataBytes := make([]byte, metadataLength)
	metadataReader := io.NewSectionReader(r.r, metadataOffset, metadataLength)
	if _, err := io.ReadFull(metadataReader, metadataBytes); err != nil {
		return err
	}

	footerBytes := make([]byte, footerLength)
	footerReader := io.NewSectionReader(r.r, footerOffset, footerLength)
	if _, err := io.ReadFull(footerReader, footerBytes); err != nil {
		return err
	}

	codec, err := r.getCodec()
	if err != nil {
		return err
	}

	metadataDecoder := codec.Decoder(bytes.NewReader(metadataBytes))
	decodedMetadataBytes, err := readAllLimited(metadataDecoder, maxMetadataSize)
	if err != nil {
		return err
	}
	r.metadata = &proto.Metadata{}
	if err := gproto.Unmarshal(decodedMetadataBytes, r.metadata); err != nil {
		return err
	}

	footerDecoder := codec.Decoder(bytes.NewReader(footerBytes))
	decodedFooterBytes, err := readAllLimited(footerDecoder, maxMetadataSize)
	if err != nil {
		return err
	}
	r.footer = &proto.Footer{}
	if err := gproto.Unmarshal(decodedFooterBytes, r.footer); err != nil {
		return err
	}

	types, err := r.getTypes()
	if err != nil {
		return err
	}
	r.schema, err = r.createSchema(types, 0)
	if err != nil {
		return err
	}
	return nil
}

func (r *Reader) getStripe(stripeNum int, included ...int) (*Stripe, error) {
	stripes, err := r.getStripes()
	if err != nil {
		return nil, err
	}
	if stripeNum < 0 {
		return nil, fmt.Errorf("stripe index %d must not be negative", stripeNum)
	}
	if stripeNum >= len(stripes) {
		return nil, io.EOF
	}
	stripe := NewStripe(stripes[stripeNum], included...)
	err = stripe.FromReader(r)
	if err != nil {
		return nil, err
	}
	return stripe, nil
}

func (r *Reader) createSchema(types []*proto.Type, rootColumn int) (*TypeDescription, error) {
	return r.createSchemaAt(types, rootColumn, 0, make(map[int]bool))
}

func (r *Reader) createSchemaAt(types []*proto.Type, rootColumn, depth int, visiting map[int]bool) (*TypeDescription, error) {
	if len(types) == 0 {
		return nil, errNoTypes
	}
	if rootColumn < 0 || rootColumn >= len(types) {
		return nil, fmt.Errorf("type index %d out of range [0,%d)", rootColumn, len(types))
	}
	if depth > maxSchemaDepth {
		return nil, fmt.Errorf("schema nesting exceeds maximum depth of %d", maxSchemaDepth)
	}
	if visiting[rootColumn] {
		return nil, fmt.Errorf("cyclic schema type reference at index %d", rootColumn)
	}
	visiting[rootColumn] = true
	defer delete(visiting, rootColumn)

	var td *TypeDescription
	var err error
	root := types[rootColumn]
	switch root.GetKind() {
	case proto.Type_BOOLEAN:
		return NewTypeDescription(SetCategory(CategoryBoolean))
	case proto.Type_BINARY:
		return NewTypeDescription(SetCategory(CategoryBinary))
	case proto.Type_LONG:
		return NewTypeDescription(SetCategory(CategoryLong))
	case proto.Type_INT:
		return NewTypeDescription(SetCategory(CategoryInt))
	case proto.Type_SHORT:
		return NewTypeDescription(SetCategory(CategoryShort))
	case proto.Type_BYTE:
		return NewTypeDescription(SetCategory(CategoryByte))
	case proto.Type_FLOAT:
		return NewTypeDescription(SetCategory(CategoryFloat))
	case proto.Type_DOUBLE:
		return NewTypeDescription(SetCategory(CategoryDouble))
	case proto.Type_DECIMAL:
		td, err = NewTypeDescription(SetCategory(CategoryDecimal))
		if err != nil {
			return nil, err
		}
		precision := int(root.GetPrecision())
		scale := int(root.GetScale())
		if precision != 0 {
			if precision < 1 || precision > maxPrecision {
				return nil, fmt.Errorf("precision %d is out of range of 1 .. %d", precision, maxPrecision)
			}
			td.precision = precision
		}
		if scale != 0 || precision != 0 {
			if scale < 0 || scale > maxScale || scale > td.precision {
				return nil, fmt.Errorf("scale %d is out of range", scale)
			}
			td.scale = scale
		}
		return td, nil
	case proto.Type_STRING:
		return NewTypeDescription(SetCategory(CategoryString))
	case proto.Type_CHAR:
		td, err = NewTypeDescription(SetCategory(CategoryChar))
		if err != nil {
			return nil, err
		}
		length := int(root.GetMaximumLength())
		if length != 0 {
			err = td.withMaxLength(length)
			if err != nil {
				return nil, err
			}
		}
		return td, nil
	case proto.Type_VARCHAR:
		td, err = NewTypeDescription(SetCategory(CategoryVarchar))
		if err != nil {
			return nil, err
		}
		length := int(root.GetMaximumLength())
		if length != 0 {
			err = td.withMaxLength(length)
			if err != nil {
				return nil, err
			}
		}
		return td, nil
	case proto.Type_TIMESTAMP:
		return NewTypeDescription(SetCategory(CategoryTimestamp))
	case proto.Type_DATE:
		return NewTypeDescription(SetCategory(CategoryDate))
	case proto.Type_LIST:
		subTypes := root.GetSubtypes()
		if len(subTypes) != 1 {
			return nil, fmt.Errorf("unexpected number of subtypes for list: %v", len(subTypes))
		}
		child, err := r.createSchemaAt(types, int(subTypes[0]), depth+1, visiting)
		if err != nil {
			return nil, err
		}
		return createList(child)
	case proto.Type_MAP:
		subTypes := root.GetSubtypes()
		if len(subTypes) != 2 {
			return nil, fmt.Errorf("unexpected number of subtypes for map: %v", len(subTypes))
		}
		key, err := r.createSchemaAt(types, int(subTypes[0]), depth+1, visiting)
		if err != nil {
			return nil, err
		}
		value, err := r.createSchemaAt(types, int(subTypes[1]), depth+1, visiting)
		if err != nil {
			return nil, err
		}
		return createMap(key, value)
	case proto.Type_UNION:
		td, err := NewTypeDescription(SetCategory(CategoryUnion))
		if err != nil {
			return nil, err
		}
		subTypes := root.GetSubtypes()
		for f := 0; f < len(subTypes); f++ {
			child, err := r.createSchemaAt(types, int(subTypes[f]), depth+1, visiting)
			if err != nil {
				return nil, err
			}
			if err := td.addUnionChild(child); err != nil {
				return nil, err
			}
		}
		return td, nil
	case proto.Type_STRUCT:
		td, err = NewTypeDescription(SetCategory(CategoryStruct))
		if err != nil {
			return nil, err
		}
		subTypes := root.GetSubtypes()
		fieldNames := root.GetFieldNames()
		if len(fieldNames) != len(subTypes) {
			return nil, fmt.Errorf("struct has %d field names but %d subtypes", len(fieldNames), len(subTypes))
		}
		for f := 0; f < len(subTypes); f++ {
			child, err := r.createSchemaAt(types, int(subTypes[f]), depth+1, visiting)
			if err != nil {
				return nil, err
			}
			if err := td.addField(fieldNames[f], child); err != nil {
				return nil, err
			}
		}
		return td, nil
	default:
		return nil, fmt.Errorf("unsupported kind: %s", root.GetKind())
	}
}

func (r *Reader) getTypes() ([]*proto.Type, error) {
	if r.footer != nil {
		return r.footer.GetTypes(), nil
	}
	return nil, errNoFooter
}

func (r *Reader) getStripes() ([]*proto.StripeInformation, error) {
	if r.footer != nil {
		return r.footer.GetStripes(), nil
	}
	return nil, errNoFooter
}

func (r *Reader) Close() error {
	if r.closer == nil {
		return nil
	}
	closer := r.closer
	r.closer = nil
	return closer.Close()
}

func (r *Reader) Select(fields ...string) *Cursor {
	cursor := &Cursor{Reader: r}
	return cursor.Select(fields...)
}

func (r *Reader) NumRows() int {
	return int(r.footer.GetNumberOfRows())
}

func (r *Reader) NumStripes() (int, error) {
	stripes, err := r.getStripes()
	if err != nil {
		return 0, err
	}

	return len(stripes), nil
}

type Stripe struct {
	included []int
	*proto.StripeInformation
	columns        map[int]*proto.ColumnEncoding
	writerTimezone string
	streamMap
}

func NewStripe(info *proto.StripeInformation, included ...int) *Stripe {
	return &Stripe{
		StripeInformation: info,
		included:          included,
		columns:           make(map[int]*proto.ColumnEncoding),
		streamMap:         make(streamMap),
	}
}

func (s *Stripe) FromReader(r *Reader) error {
	if err := s.unmarshalStripeFooter(r); err != nil {
		return err
	}
	return nil
}

func (s *Stripe) unmarshalStripeFooter(r *Reader) error {
	fileSize := r.r.Size()
	offset64 := s.GetOffset()
	if offset64 > uint64(fileSize) {
		return fmt.Errorf("invalid stripe offset %d for file size %d", offset64, fileSize)
	}
	stripeOffset := int64(offset64)
	indexLen64 := s.GetIndexLength()
	dataLen64 := s.GetDataLength()
	if indexLen64 > uint64(fileSize-stripeOffset) || dataLen64 > uint64(fileSize-stripeOffset)-indexLen64 {
		return fmt.Errorf("invalid stripe data lengths")
	}
	stripeFooterOffset := stripeOffset + int64(indexLen64) + int64(dataLen64)
	footerLen64 := s.GetFooterLength()
	if footerLen64 > uint64(fileSize-stripeFooterOffset) || footerLen64 > maxMetadataSize {
		return fmt.Errorf("invalid stripe footer length %d", footerLen64)
	}
	stripeFooterLength := int64(footerLen64)
	stripeFooterReader := io.NewSectionReader(r.r, stripeFooterOffset, stripeFooterLength)

	codec, err := r.getCodec()
	if err != nil {
		return err
	}

	stripeFooterDecoded := codec.Decoder(stripeFooterReader)
	decodedStripeFooterBytes, err := readAllLimited(stripeFooterDecoded, maxMetadataSize)
	if err != nil {
		return err
	}

	stripeFooter := &proto.StripeFooter{}
	if err := gproto.Unmarshal(decodedStripeFooterBytes, stripeFooter); err != nil {
		return err
	}

	columns := stripeFooter.GetColumns()
	for i, column := range columns {
		s.columns[i] = column
	}
	s.writerTimezone = stripeFooter.GetWriterTimezone()

	streamOffset := stripeOffset
	streamsProto := stripeFooter.GetStreams()

	if len(streamsProto) == 0 {
		return io.EOF
	}

	for _, stream := range streamsProto {
		columnID := int(stream.GetColumn())
		streamLength64 := stream.GetLength()
		remaining := fileSize - streamOffset
		if streamLength64 > uint64(remaining) {
			return fmt.Errorf("stream length %d exceeds remaining file size %d", streamLength64, remaining)
		}
		streamLength := int64(streamLength64)
		var include bool
		for i := range s.included {
			if s.included[i] == columnID {
				include = true
				break
			}
		}
		if include {
			streamReader := io.NewSectionReader(r.r, streamOffset, streamLength)
			dec := codec.Decoder(streamReader)
			dec = &limitedStreamReader{r: dec, remaining: maxStripeStreamSize}
			name := streamName{
				columnID: columnID,
				kind:     stream.GetKind(),
			}
			s.streamMap.set(name, dec)
		}
		streamOffset += streamLength
	}

	return nil
}

func (s *Stripe) getColumn(columnID int) (*proto.ColumnEncoding, error) {
	if columnID < 0 || columnID >= len(s.columns) || s.columns[columnID] == nil {
		return nil, fmt.Errorf("column: %v does not exist", columnID)
	}
	return s.columns[columnID], nil
}
