# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [v0.3.0] - 2026-12-28

### Added

- Added a build-tagged E2E ORC compatibility suite (`e2e/`) and CI workflow that cross-validates `orc-go` against PyArrow in both read and write directions across all compression codecs, dates, timestamps (epoch, pre-epoch, post-2038, far future), decimals, nulls, strings, nested structs, and multiple stripes, producing deterministic ORC files, canonical JSON, and a `report.json` artifact.
- Added race-detector tests for concurrent writes, shared schemas, and concurrent Zstd use.
- Added malformed-input, resource-limit, and fuzz seed tests covering reader hardening.
- Added regression tests for map, cursor, timestamp, writer semantics, and codec/streaming round-trips.

### Changed

- Lowered `DefaultStripeTargetSize` from 200 MiB to 64 MiB to match the Hive/Hadoop ORC default, reducing peak per-writer stripe memory.
- Made `Writer.Write`/`Flush`/`Close` safe for concurrent callers and synchronized lazy `TypeDescription` ID assignment.
- Made Zstd concurrency configurable via `CompressionZstd.Concurrency`, defaulting to `GOMAXPROCS`.
- Optimized write and read hot paths: direct uncompressed stream writes, fewer per-byte allocations, stack buffers for bit packing, buffer reuse, streaming stripe decompression, streaming direct string encoding after 1024 samples, pooled zlib encoders, and reusable flate readers and block decoder buffers.
- Updated dependencies (`snappy` v1.0.0, `lz4/v4` v4.2.0), migrated the protobuf runtime to `google.golang.org/protobuf`, and replaced deprecated `io/ioutil` usage.

### Fixed

- Fixed pre-epoch timestamp encoding to split seconds and nanoseconds using truncation toward zero, matching PyArrow and pyorc behavior for negative timestamps with fractional seconds.
- Hardened the reader against malformed ORC files: validated magic bytes, postscript length, footer/metadata bounds and decompression limits, schema subtype indices, field names, nesting depth and cycles; returned errors for missing required or row-index streams; rejected negative stripe indexes; propagated truncated stream failures; guarded string, binary, union, RLE and varint decoders; closed the underlying file in `Reader.Close`; fixed `String()` panic on end-of-string parse errors.
- Fixed map reader child progression and error propagation, empty-map writing, accepting `[]MapEntry` on write, `Cursor.SelectStripe` state reset, `Cursor.Scan` pointer assignment, nil/map struct values, nil union values, schema tag validation, decimal scale/precision validation, date writing using the value's calendar date, signed tinyint statistics, and `Writer` guards against double `Close`, writes after `Close`, and nil schemas.
- Fixed sparse column IDs in statistics and writer maps, `int64` overflow for `uint64` values in `IntegerStatistics`, pointer compression codecs in `SetCompression`, nil codec handling in `NewBufferedWriter`, position recording when row indexes are disabled, stray debug output in `createList`, and `stringPosition.String` at end-of-string positions.

## [v0.2.1] - 2026-12-26

### Added

- Added regression tests for ORC column statistics, row index disabling, and `decimal(p,0)` schema parsing.

### Fixed

- Fixed column statistics for Hive compatibility: boolean bucket counts now track true values, timestamp bounds are written in milliseconds with conservative min/max rounding, tinyint columns emit integer statistics, nulls are excluded from `numberOfValues`, and multi-stripe merging no longer mutates earlier stripe statistics.
- Disabled row index emission (`rowIndexStride = 0`) because position recording was incomplete and caused Hive seek failures on files larger than one row-index stride.
- Fixed reader schema parsing for decimal columns with scale 0 (for example `decimal(5,0)`).

## [v0.2.0] - 2026-12-26

### Added

- **Full Primitive Write Support**
  - **`Char` (`CategoryChar`)**: Full write support via `StringTreeWriter`, plus `MaximumLength` schema preservation on read and string statistics support.
  - **`TinyInt` (`CategoryByte`)**: Added `ByteTreeWriter` using `RunLengthByteWriter` (`DIRECT` encoding), accepting `int8`, `byte`, and `nil`.
  - **`Binary` (`CategoryBinary`)**: Added `BinaryTreeWriter` (`DIRECT_V2` length + raw data stream), accepting `[]byte` (including empty slices) and `nil`.
  - **`Decimal` (`CategoryDecimal`)**: Added `DecimalTreeWriter` (`DIRECT_V2` signed scale + zigzag unbounded Base128 varint mantissa), accepting `Decimal`, `*Decimal`, and `nil`.
- **Primitive Type Calibration & Boundary Test Suite**
  - Added `TestPrimitiveTypeCalibration` covering all 14 primitive ORC types across all 5 compression codecs (`NONE`, `ZLIB`, `SNAPPY`, `LZ4`, `ZSTD`), verifying exact IEEE-754 float bits (`-0.0`, `±Inf`, `NaN`, subnormals), signed integer min/max, 38-digit 128-bit decimals, pre-epoch dates/timestamps, UTF-8/control chars, and empty vs `nil` binary.
  - Added `TestRLEAndNullBoundaryPatterns` exercising long RLE repeat/literal runs, all-null columns, and dictionary/direct string transitions.

### Fixed

- Fixed `DateTreeReader.Value()` missing `IsPresent()` check, which caused row misalignment whenever a `date` column contained `NULL` values.
- Fixed `DateTreeWriter.Write()` to also accept `orc.Date` values directly.
- Fixed 128-bit overflow in `decodeBase128Varint` (bit-shifting in `int64`) and `scaleToDenominator` (`scale > 18`) for high-precision decimals.
- Fixed `BinaryTreeReader.Binary()` empty slice EOF handling and potential short reads in `BinaryTreeReader` and `FloatTreeReader`.

## [v0.1.0] - 2026-12-26

First tagged release of `github.com/wgzhao/orc-go` (forked from `github.com/scritchley/orc`), focused on pure-Go (`CGO_ENABLED=0`) ORC reading and writing with full compression codec compatibility across Apache Hive, Spark, and Trino.

### Added

- **Pure-Go ORC Block Compression Codecs**
  - **Snappy** (`orc.CompressionSnappy`): Raw Snappy block encoding & decoding via `github.com/golang/snappy`.
  - **LZ4** (`orc.CompressionLz4`): Raw LZ4 block encoding & decoding via `github.com/pierrec/lz4/v4`, respecting `PostScript.CompressionBlockSize`.
  - **Zstd** (`orc.CompressionZstd`): RFC 8878 Zstd frame-per-chunk encoding & decoding via `github.com/klauspost/compress/zstd` with concurrency-safe stateless reuse.
- **ORC 3-Byte Chunk Header Framing**
  - Strict `1 bit isOriginal + 23 bit length` little-endian framing, automatic multi-chunk splitting (`DefaultCompressionChunkSize = 256 KiB`), and automatic uncompressed fallback (`isOriginal = true`) when compression does not shrink a chunk.
- **Go Modules & CI**
  - Migrated to Go modules (`module github.com/wgzhao/orc-go`) with zero CGO dependencies (`CGO_ENABLED=0` static cross-compilation verified).
  - Added GitHub Actions workflows for CI (`gofmt`, `go vet`, `go test -race`, static Linux build) and automated `pkg.go.dev` publishing.
- **Compatibility Tests**
  - Added wire-format verification and full Writer/Reader round-trip tests for Snappy, LZ4, and Zstd.
  - Enabled official Apache ORC test fixture `examples/TestVectorOrcFile.testLz4.orc`.

### Fixed

- Fixed off-by-one `1<<23` chunk length overflow check in 3-byte ORC header encoding.
- Fixed potential short-read and `(0, nil)` loop issues in `ZLIB` and block chunk header decoding.
- Fixed `NewBufferedWriter` falling back to 1024-byte chunks for non-ZLIB compression codecs instead of `DefaultCompressionChunkSize`.

### Removed

- Removed legacy `.travis.yml` configuration and outdated Travis / gocover / godoc badges.
