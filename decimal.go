package orc

import (
	"io"
	"math/big"
)

// Decimal is a decimal type.
type Decimal struct {
	Int   *big.Int
	Scale int64
}

func NewDecimal(mant *big.Int, scale int64) Decimal {
	return Decimal{
		Int:   mant,
		Scale: scale,
	}
}

func (d Decimal) String() string {
	var f big.Rat
	f.SetFrac(d.Int, scaleToDenominator(d.Scale))
	return f.FloatString(int(d.Scale))
}

func (d Decimal) Float64() float64 {
	var f big.Rat
	f.SetFrac(d.Int, scaleToDenominator(d.Scale))
	fl, _ := f.Float64()
	return fl
}

func (d Decimal) Float32() float32 {
	var f big.Rat
	f.SetFrac(d.Int, scaleToDenominator(d.Scale))
	fl, _ := f.Float32()
	return fl
}

// MarshalJSON implements the json.Marshaller interface.
func (d Decimal) MarshalJSON() ([]byte, error) {
	return []byte(d.String()), nil
}

func scaleToDenominator(i int64) *big.Int {
	if i <= 0 {
		return big.NewInt(1)
	}
	return new(big.Int).Exp(big.NewInt(10), big.NewInt(i), nil)
}

// encodeBase128Varint encodes a signed big.Int as an ORC zigzag Base128 varint.
func encodeBase128Varint(w io.ByteWriter, v *big.Int) error {
	z := zigzagEncodeBigInt(v)
	for {
		b := byte(z.Uint64() & 0x7f)
		z.Rsh(z, 7)
		if z.Sign() > 0 {
			b |= 0x80
		}
		if err := w.WriteByte(b); err != nil {
			return err
		}
		if z.Sign() == 0 {
			return nil
		}
	}
}

func zigzagEncodeBigInt(i *big.Int) *big.Int {
	var z big.Int
	if i.Sign() >= 0 {
		return z.Lsh(i, 1)
	}
	// For negative values, zigzag maps -n to 2*n - 1 without relying on fixed bit-width.
	z.Neg(i)
	z.Lsh(&z, 1)
	return z.Sub(&z, big.NewInt(1))
}

// decodeBase128Varint decodes an unbounded Base128 varint
// from r, returning a big.Int or an error.
func decodeBase128Varint(r io.ByteReader) (*big.Int, error) {
	const maxVarintBytes = 256
	var result, part big.Int
	var offset uint
	for i := 0; ; i++ {
		if i >= maxVarintBytes {
			return nil, ErrCorrupt
		}
		nb, err := r.ReadByte()
		if err != nil {
			return nil, err
		}
		part.SetUint64(uint64(nb & 0x7f))
		part.Lsh(&part, offset)
		result.Or(&result, &part)
		if (nb & 0x80) == 0 {
			break
		}
		offset += 7
	}
	return zigzagDecodeBigInt(&result), nil
}

func zigzagDecodeBigInt(i *big.Int) *big.Int {
	var rh big.Int
	rh.Rsh(i, 1)
	var lh big.Int
	lh.Neg(i.And(i, big.NewInt(1)))
	var result big.Int
	return result.Xor(&rh, &lh)
}
