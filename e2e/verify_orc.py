#!/usr/bin/env python3
"""Reference ORC implementation bridge for orc-go E2E compatibility tests.

This script uses PyArrow (an independent C++ ORC implementation) to:
  * read ORC files produced by orc-go and convert them to canonical JSON rows
  * write ORC files from canonical JSON rows for orc-go to read back
"""

import argparse
import decimal
import json
import platform
import sys

import pyarrow as pa
import pyarrow.orc as orc

COMPRESSION_MAP = {
    "NONE": "UNCOMPRESSED",
    "ZLIB": "ZLIB",
    "SNAPPY": "SNAPPY",
    "LZ4": "LZ4",
    "ZSTD": "ZSTD",
}


def decimal_unscaled(value, scale):
    if value.is_nan() or value.is_infinite():
        raise ValueError(f"invalid decimal {value}")
    sign, digits, exponent = value.as_tuple()
    unscaled = 0
    for digit in digits:
        unscaled = unscaled * 10 + digit
    if sign:
        unscaled = -unscaled
    shift = exponent + scale
    if shift >= 0:
        unscaled *= 10 ** shift
    else:
        divisor = 10 ** (-shift)
        if unscaled % divisor != 0:
            raise ValueError(f"decimal {value} does not fit scale {scale}")
        unscaled //= divisor
    return unscaled


def format_unscaled_decimal(unscaled, scale):
    sign = "-" if unscaled < 0 else ""
    digits = str(abs(unscaled))
    if scale == 0:
        return sign + digits
    if len(digits) <= scale:
        digits = "0" * (scale - len(digits) + 1) + digits
    return sign + digits[:-scale] + "." + digits[-scale:]


def canonical_decimal(value, scale):
    if value is None:
        return None
    return format_unscaled_decimal(decimal_unscaled(value, scale), scale)


def parse_decimal(value, precision, scale):
    if value is None:
        return None
    dec = decimal.Decimal(value)
    unscaled = decimal_unscaled(dec, scale)
    limit = 10 ** precision
    if abs(unscaled) >= limit:
        raise ValueError(
            f"decimal {value!r} exceeds precision {precision}"
        )
    return dec


def convert_array(array, spec):
    array = array.combine_chunks() if hasattr(array, "combine_chunks") else array
    kind = spec["type"]
    if kind == "int":
        return [None if v is None else str(v) for v in array.to_pylist()]
    if kind == "date":
        values = array.cast(pa.int32()).to_pylist()
        return [None if v is None else str(v) for v in values]
    if kind == "timestamp":
        values = array.cast(pa.int64()).to_pylist()
        return [None if v is None else str(v) for v in values]
    if kind == "decimal":
        scale = spec.get("scale", 0)
        return [canonical_decimal(v, scale) for v in array.to_pylist()]
    if kind == "boolean":
        return [
            None if v is None else ("true" if v else "false")
            for v in array.to_pylist()
        ]
    if kind == "string":
        return array.to_pylist()
    if kind == "struct":
        nulls = array.is_null().to_pylist()
        children = {}
        for idx, field_spec in enumerate(spec["fields"]):
            children[field_spec["name"]] = convert_array(
                array.field(idx), field_spec
            )
        result = []
        for row in range(len(array)):
            if nulls[row]:
                result.append(None)
            else:
                result.append(
                    {
                        field_spec["name"]: children[field_spec["name"]][row]
                        for field_spec in spec["fields"]
                    }
                )
        return result
    raise ValueError(f"unsupported type: {kind}")


def build_array(values, spec):
    kind = spec["type"]
    if kind == "int":
        return pa.array(
            [None if v is None else int(v) for v in values], type=pa.int32()
        )
    if kind == "date":
        return pa.array(
            [None if v is None else int(v) for v in values], type=pa.int32()
        ).cast(pa.date32())
    if kind == "timestamp":
        return pa.array(
            [None if v is None else int(v) for v in values], type=pa.int64()
        ).cast(pa.timestamp("ns"))
    if kind == "decimal":
        precision = spec["precision"]
        scale = spec.get("scale", 0)
        decs = [parse_decimal(v, precision, scale) for v in values]
        return pa.array(decs, type=pa.decimal128(precision, scale))
    if kind == "boolean":
        return pa.array(
            [None if v is None else v == "true" for v in values],
            type=pa.bool_(),
        )
    if kind == "string":
        return pa.array(values, type=pa.string())
    if kind == "struct":
        child_arrays = []
        names = []
        for field_spec in spec["fields"]:
            name = field_spec["name"]
            names.append(name)
            child_values = [
                None if row is None else row.get(name) for row in values
            ]
            child_arrays.append(build_array(child_values, field_spec))
        mask = pa.array([row is None for row in values], type=pa.bool_())
        return pa.StructArray.from_arrays(
            child_arrays, names=names, mask=mask
        )
    raise ValueError(f"unsupported type: {kind}")


def build_table(rows, spec):
    arrays = []
    fields = []
    for col_idx, col_spec in enumerate(spec["columns"]):
        values = [row[col_idx] for row in rows]
        arr = build_array(values, col_spec)
        arrays.append(arr)
        if col_spec["type"] == "struct":
            arrow_type = arr.type
        else:
            arrow_type = arr.type
        fields.append(pa.field(col_spec["name"], arrow_type))
    return pa.Table.from_arrays(arrays, schema=pa.schema(fields))


def cmd_version(_args):
    print(
        json.dumps(
            {
                "pyarrow": pa.__version__,
                "python": platform.python_version(),
                "implementation": "pyarrow",
            },
            sort_keys=True,
        )
    )


def cmd_read(args):
    with open(args.spec, encoding="utf-8") as f:
        spec = json.load(f)
    table = orc.read_table(args.input)
    if table.num_rows == 0:
        rows = []
    else:
        columns = []
        for col_spec in spec["columns"]:
            columns.append(convert_array(table.column(col_spec["name"]), col_spec))
        rows = [
            [columns[col_idx][row_idx] for col_idx in range(len(columns))]
            for row_idx in range(table.num_rows)
        ]
    with open(args.output, "w", encoding="utf-8") as f:
        json.dump(rows, f, ensure_ascii=False, sort_keys=True, indent=1)
        f.write("\n")


def cmd_write(args):
    with open(args.spec, encoding="utf-8") as f:
        spec = json.load(f)
    with open(args.input, encoding="utf-8") as f:
        rows = json.load(f)

    compression = COMPRESSION_MAP[args.compression]
    table = build_table(rows, spec)
    orc.write_table(
        table,
        args.output,
        compression=compression,
        stripe_size=args.stripe_size,
        batch_size=args.batch_size,
        compression_block_size=args.block_size,
        row_index_stride=10000,
    )


def main():
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="command", required=True)

    version = sub.add_parser("version")
    version.set_defaults(func=cmd_version)

    read = sub.add_parser("read")
    read.add_argument("--input", required=True)
    read.add_argument("--spec", required=True)
    read.add_argument("--output", required=True)
    read.set_defaults(func=cmd_read)

    write = sub.add_parser("write")
    write.add_argument("--input", required=True)
    write.add_argument("--spec", required=True)
    write.add_argument("--output", required=True)
    write.add_argument("--compression", required=True, choices=sorted(COMPRESSION_MAP))
    write.add_argument("--stripe-size", type=int, default=1024)
    write.add_argument("--block-size", type=int, default=65536)
    write.add_argument("--batch-size", type=int, default=128)
    write.set_defaults(func=cmd_write)

    args = parser.parse_args()
    args.func(args)


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:  # pragma: no cover - CLI error reporting
        print(f"verify_orc.py error: {exc}", file=sys.stderr)
        sys.exit(1)
