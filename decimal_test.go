package orc

import (
	"bytes"
	"encoding/json"
	"math/big"
	"testing"
)

func TestDecimal(t *testing.T) {

	d := Decimal{big.NewInt(-8361232), 4}

	if v := d.Float64(); v != -836.1232 {
		t.Errorf("Test failed, expected -836.1232 got %v", v)
	}

	if v := d.Float32(); v != -836.1232 {
		t.Errorf("Test failed, expected -836.1232 got %v", v)
	}

	byt, err := json.Marshal(d)
	if err != nil {
		t.Fatal(err)
	}
	expected := []byte(`-836.1232`)
	if !bytes.Equal(byt, expected) {
		t.Errorf("Test failed, expected %s got %s", expected, byt)
	}

	// Verify >18 scale works without int64 overflow.
	bigScale := Decimal{big.NewInt(12345), 20}
	if got, want := bigScale.String(), "0.00000000000000012345"; got != want {
		t.Errorf("bigScale.String() = %s, want %s", got, want)
	}
}

func TestDecimalBase128VarintRoundTrip(t *testing.T) {
	values := []string{
		"0",
		"1",
		"-1",
		"63",
		"-64",
		"127",
		"-128",
		"9223372036854775807",
		"-9223372036854775808",
		"99999999999999999999999999999999999999",
		"-99999999999999999999999999999999999999",
	}

	for _, s := range values {
		want, ok := new(big.Int).SetString(s, 10)
		if !ok {
			t.Fatalf("invalid test big.Int %q", s)
		}
		var buf bytes.Buffer
		if err := encodeBase128Varint(&buf, want); err != nil {
			t.Fatalf("encodeBase128Varint(%s) error: %v", s, err)
		}
		got, err := decodeBase128Varint(&buf)
		if err != nil {
			t.Fatalf("decodeBase128Varint(%s) error: %v", s, err)
		}
		if got.Cmp(want) != 0 {
			t.Errorf("round-trip %s: got %s", want.String(), got.String())
		}
		if buf.Len() != 0 {
			t.Errorf("round-trip %s: %d trailing bytes left", s, buf.Len())
		}
	}
}
