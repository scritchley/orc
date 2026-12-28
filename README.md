# orc-go

[![CI](https://github.com/wgzhao/orc-go/actions/workflows/ci.yml/badge.svg)](https://github.com/wgzhao/orc-go/actions/workflows/ci.yml)
[![Go Reference](https://pkg.go.dev/badge/github.com/wgzhao/orc-go.svg)](https://pkg.go.dev/github.com/wgzhao/orc-go)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

Pure Go reader and writer for the [Apache ORC](https://orc.apache.org/) columnar file format, forked from `github.com/scritchley/orc`.

## Highlights

- **100% Pure Go (`CGO_ENABLED=0`)**: Static cross-compilation friendly with no C/JNI dependencies.
- **Full ORC Compression Support**: Implements the ORC 3-byte chunk header (`1 bit isOriginal + 23 bit length`) with pure-Go codecs for **NONE**, **ZLIB**, **SNAPPY**, **LZ4**, and **ZSTD**, producing files binary-compatible with Apache Hive, Spark, and Trino.
- **Column Projection & Stripe Selection**: Read only the columns and stripes you need via `Reader.Select(...)` and `Cursor`.

## Installation

```bash
go get github.com/wgzhao/orc-go
```

## Compression Support

| Compression Kind | Codec Type             | Read | Write | Wire Format / Implementation                            |
|------------------|------------------------|------|-------|---------------------------------------------------------|
| `NONE`           | `orc.CompressionNone`  | ✓    | ✓     | Uncompressed                                            |
| `ZLIB`           | `orc.CompressionZlib`  | ✓    | ✓     | Raw DEFLATE (`compress/flate`)                          |
| `SNAPPY`         | `orc.CompressionSnappy`| ✓    | ✓     | Raw Snappy block (`github.com/golang/snappy`)           |
| `LZ4`            | `orc.CompressionLz4`   | ✓    | ✓     | Raw LZ4 block (`github.com/pierrec/lz4/v4`)             |
| `ZSTD`           | `orc.CompressionZstd`  | ✓    | ✓     | RFC 8878 Zstd frame (`github.com/klauspost/compress`)   |

Per the ORC specification, when compressing a chunk does not reduce its size, the writer automatically stores the chunk uncompressed (`isOriginal = true`).

## Type Support

| ORC Type             | Read | Write | Go Type                             |
|----------------------|------|-------|-------------------------------------|
| SmallInt, Int, BigInt| ✓    | ✓     | `int64`                             |
| Float, Double        | ✓    | ✓     | `orc.Float` (`float32`), `orc.Double` (`float64`) |
| String, VarChar, Char| ✓    | ✓     | `string`                            |
| Boolean              | ✓    | ✓     | `bool`                              |
| TinyInt              | ✓    | ✓     | `int8` (`byte` also accepted on write) |
| Binary               | ✓    | ✓     | `[]byte`                            |
| Decimal              | ✓    | ✓     | `orc.Decimal`                       |
| Date                 | ✓    | ✓     | `orc.Date` (`time.Time`)            |
| Timestamp            | ✓    | ✓     | `time.Time`                         |
| Struct               | ✓    | ✓     | `orc.Struct` (`map[string]any`)     |
| List                 | ✓    | ✓     | `[]any`                             |
| Map                  | ✓    | ✓     | `[]orc.MapEntry`                    |
| Union                | ✓    | ✓     | `any`                               |

## Usage

### Reading an ORC File

```go
package main

import (
	"log"

	"github.com/wgzhao/orc-go"
)

func main() {
	r, err := orc.Open("./examples/demo-12-zlib.orc")
	if err != nil {
		log.Fatal(err)
	}
	defer r.Close()

	// Select only the columns you need.
	c := r.Select("_col0", "_col1", "_col2")
	for c.Stripes() {
		for c.Next() {
			log.Println(c.Row())
		}
	}
	if err := c.Err(); err != nil {
		log.Fatal(err)
	}
}
```

### Writing an ORC File with Compression

```go
package main

import (
	"log"
	"os"
	"time"

	"github.com/wgzhao/orc-go"
)

func main() {
	f, err := os.Create("output.orc")
	if err != nil {
		log.Fatal(err)
	}
	defer f.Close()

	schema, err := orc.ParseSchema("struct<id:bigint,name:string,created_at:timestamp>")
	if err != nil {
		log.Fatal(err)
	}

	// Swap CompressionZstd{} with CompressionLz4{}, CompressionSnappy{},
	// CompressionZlib{Level: flate.DefaultCompression}, or CompressionNone{}.
	w, err := orc.NewWriter(
		f,
		orc.SetSchema(schema),
		orc.SetCompression(orc.CompressionZstd{}),
	)
	if err != nil {
		log.Fatal(err)
	}

	if err := w.Write(int64(1), "alice", time.Now().UTC()); err != nil {
		log.Fatal(err)
	}
	if err := w.Close(); err != nil {
		log.Fatal(err)
	}
}
```

## CLI Tool (`orc-tools`)

A pure-Go port modeled after the official Apache ORC Java Tools is provided under `tools/orc-tools`:

- `meta` — print file metadata, schema, compression, stripes, and statistics (`-r` JSON, `-v` stripe statistics)
- `data` — print rows as JSON Lines (default) or CSV (`-f csv --header -S ','`, `-n`, `-c`)
- `count` — recursively find `*.orc` files and print row counts (`-v` per file)
- `scan` — read files for integrity checking and benchmarking (`-s` schema, `-v` continue on error, `-c`)
- `sizes` — report on-disk byte size and share per column (`--json`)
- `json-schema` — infer ORC schema from JSON documents (`-p` pretty, `-f` flat, `-t` Hive DDL)
- `convert` — convert CSV, JSON/JSONL, or ORC files into an ORC file (`-o`, `--schema`, `--compress`, `-S`, `--header`)
- `merge` — merge multiple same-schema ORC files into one (`-o`, `--compress`)
- `version` — print the `orc-tools` version

Prebuilt static binaries (`darwin/arm64`, `linux/amd64`, `linux/arm64`, `windows/amd64`) and `checksums.txt` are attached to each tagged GitHub Release.

## Development & Testing

```bash
go vet ./...
go test -race ./...
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build ./...
```

## License

MIT License. See [LICENSE](LICENSE) for details.
