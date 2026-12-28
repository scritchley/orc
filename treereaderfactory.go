package orc

import (
	"fmt"
	"io"

	"github.com/wgzhao/orc-go/proto"
)

func requireStream(s *Stripe, id int, kind proto.Stream_Kind) (io.Reader, error) {
	name := streamName{columnID: id, kind: kind}
	r := s.get(name)
	if r == nil {
		return nil, fmt.Errorf("missing stream %s", name)
	}
	return r, nil
}

func createTreeReader(schema *TypeDescription, s *Stripe) (TreeReader, error) {
	id := schema.getID()
	encoding, err := s.getColumn(id)
	if err != nil {
		return nil, err
	}
	switch category := schema.getCategory(); category {
	case CategoryBoolean:
		data, err := requireStream(s, id, proto.Stream_DATA)
		if err != nil {
			return nil, err
		}
		return NewBooleanTreeReader(
			s.get(streamName{id, proto.Stream_PRESENT}),
			data,
			encoding,
		)
	case CategoryByte:
		data, err := requireStream(s, id, proto.Stream_DATA)
		if err != nil {
			return nil, err
		}
		return NewByteTreeReader(
			s.get(streamName{id, proto.Stream_PRESENT}),
			data,
			encoding,
		)
	case CategoryShort, CategoryInt, CategoryLong:
		data, err := requireStream(s, id, proto.Stream_DATA)
		if err != nil {
			return nil, err
		}
		return NewIntegerTreeReader(
			s.get(streamName{id, proto.Stream_PRESENT}),
			data,
			encoding,
		)
	case CategoryFloat:
		data, err := requireStream(s, id, proto.Stream_DATA)
		if err != nil {
			return nil, err
		}
		return NewFloatTreeReader(
			4, // Byte width
			s.get(streamName{id, proto.Stream_PRESENT}),
			data,
			encoding,
		)
	case CategoryDouble:
		data, err := requireStream(s, id, proto.Stream_DATA)
		if err != nil {
			return nil, err
		}
		return NewFloatTreeReader(
			8, // Byte width
			s.get(streamName{id, proto.Stream_PRESENT}),
			data,
			encoding,
		)
	case CategoryString, CategoryVarchar, CategoryChar:
		data, err := requireStream(s, id, proto.Stream_DATA)
		if err != nil {
			return nil, err
		}
		length, err := requireStream(s, id, proto.Stream_LENGTH)
		if err != nil {
			return nil, err
		}
		var dict io.Reader
		if kind := encoding.GetKind(); kind == proto.ColumnEncoding_DICTIONARY || kind == proto.ColumnEncoding_DICTIONARY_V2 {
			dict, err = requireStream(s, id, proto.Stream_DICTIONARY_DATA)
			if err != nil {
				return nil, err
			}
		}
		return NewStringTreeReader(
			s.get(streamName{id, proto.Stream_PRESENT}),
			data,
			length,
			dict,
			encoding,
		)
	case CategoryDate:
		data, err := requireStream(s, id, proto.Stream_DATA)
		if err != nil {
			return nil, err
		}
		return NewDateTreeReader(
			s.get(streamName{id, proto.Stream_PRESENT}),
			data,
			encoding,
		)
	case CategoryTimestamp:
		data, err := requireStream(s, id, proto.Stream_DATA)
		if err != nil {
			return nil, err
		}
		secondary, err := requireStream(s, id, proto.Stream_SECONDARY)
		if err != nil {
			return nil, err
		}
		return NewTimestampTreeReader(
			s.get(streamName{id, proto.Stream_PRESENT}),
			data,
			secondary,
			encoding,
		)
	case CategoryBinary:
		data, err := requireStream(s, id, proto.Stream_DATA)
		if err != nil {
			return nil, err
		}
		length, err := requireStream(s, id, proto.Stream_LENGTH)
		if err != nil {
			return nil, err
		}
		return NewBinaryTreeReader(
			s.get(streamName{id, proto.Stream_PRESENT}),
			data,
			length,
			encoding,
		)
	case CategoryDecimal:
		data, err := requireStream(s, id, proto.Stream_DATA)
		if err != nil {
			return nil, err
		}
		secondary, err := requireStream(s, id, proto.Stream_SECONDARY)
		if err != nil {
			return nil, err
		}
		return NewDecimalTreeReader(
			s.get(streamName{id, proto.Stream_PRESENT}),
			data,
			secondary,
			encoding,
			schema.precision,
			schema.scale,
		)
	case CategoryList:
		if len(schema.children) != 1 {
			return nil, fmt.Errorf("expect 1 child for list type, got: %v", len(schema.children))
		}
		length, err := requireStream(s, id, proto.Stream_LENGTH)
		if err != nil {
			return nil, err
		}
		valueReader, err := createTreeReader(schema.children[0], s)
		if err != nil {
			return nil, err
		}
		return NewListTreeReader(
			s.get(streamName{id, proto.Stream_PRESENT}),
			length,
			valueReader,
			encoding,
		)
	case CategoryMap:
		if len(schema.children) != 2 {
			return nil, fmt.Errorf("expect 2 children for map type, got: %v", len(schema.children))
		}
		length, err := requireStream(s, id, proto.Stream_LENGTH)
		if err != nil {
			return nil, err
		}
		keyReader, err := createTreeReader(schema.children[0], s)
		if err != nil {
			return nil, err
		}
		valueReader, err := createTreeReader(schema.children[1], s)
		if err != nil {
			return nil, err
		}
		return NewMapTreeReader(
			s.get(streamName{id, proto.Stream_PRESENT}),
			length,
			keyReader,
			valueReader,
			encoding,
		)
	case CategoryStruct:
		children := make(map[string]TreeReader)
		for i := range schema.children {
			child, err := createTreeReader(schema.children[i], s)
			if err != nil {
				return nil, err
			}
			children[schema.fieldNames[i]] = child
		}
		return NewStructTreeReader(
			s.get(streamName{id, proto.Stream_PRESENT}),
			children,
		)
	case CategoryUnion:
		data, err := requireStream(s, id, proto.Stream_DATA)
		if err != nil {
			return nil, err
		}
		children := make([]TreeReader, len(schema.children))
		for i := range schema.children {
			child, err := createTreeReader(schema.children[i], s)
			if err != nil {
				return nil, err
			}
			children[i] = child
		}
		return NewUnionTreeReader(
			s.get(streamName{id, proto.Stream_PRESENT}),
			data,
			children,
		)
	default:
		return nil, fmt.Errorf("unsupported type: %s", category)
	}
}
