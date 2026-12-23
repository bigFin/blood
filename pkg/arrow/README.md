# arrow

Pure-Blood, zero-`unsafe` Apache Arrow columnar arrays, validity bitmaps, zero-copy slicing,
schemas, record batches, SIMD/SWAR compute kernels, and interoperable Arrow IPC (Streaming and
Random-Access File / Feather v2 formats, with optional `LZ4_FRAME` and `ZSTD` body compression).
No capabilities required, no FFI (`caps: []`).

## Supported Data Types

- **Null & Boolean:** `Null`, `Boolean` (LSB-first bit-packed)
- **Fixed-width primitives:** `Int8`, `Int16`, `Int32`, `Int64`, `UInt8`, `UInt16`, `UInt32`,
  `UInt64`, `Float32`, `Float64`, `Date32`, `Date64`, `Time32` (`Second` / `Millisecond`),
  `Time64` (`Microsecond` / `Nanosecond`), `Timestamp` (`Second` / `Millisecond` / `Microsecond` /
  `Nanosecond`, optional timezone), `Duration`, `Decimal128` (`precision: 1..=38`, `scale`)
- **Variable & fixed binary / text:** `Utf8`, `LargeUtf8`, `Binary`, `LargeBinary`,
  `FixedSizeBinary`
- **Nested & dictionary:** `List`, `LargeList`, `FixedSizeList`, `Struct`, `Dictionary`
  (`Int8..64` / `UInt8..64` keys, ordered or unordered, IPC replacement and delta dictionaries)

## Core API

- **Buffers & Bitmaps:** `Buffer` (O(1) `into_slice`, compact `slice`), `BufferView`,
  `NullBuffer` (zero-allocation when all-valid, bit-offset aware, SIMD `u8x32.popcount`,
  `NullBuffer.and`), `NullView`, `BitmapBuilder`, `NullBuilder` (lazy allocation until first null),
  `count_set_bits`, `copy_bit_slice`
- **Schema & Batches:** `DataType`, `TimeUnit`, `DictKeyType`, `Field`, `MetadataEntry`, `Schema`
  (`index_of`, `project`, `validate`), `RecordBatch` (`new`, `with_row_count`, `new_empty`,
  `column`, `column_by_name`, `project`, zero-copy `into_slice` (O(columns) with column-vector
  allocation across top-level and nested structs, plus O(len) per partially null column
  including nested struct children), compact `slice`), `BatchLayout`
- **Arrays & Builders:** `Array`, `NullArray`, `BooleanArray`, `PrimitiveArray`, `BinaryArray`,
  `FixedSizeBinaryArray`, `ListArray`, `FixedSizeListArray`, `StructArray`, `DictionaryArray`,
  `PrimitiveView`, `BoolView`, `BinaryView`, `FixedSizeBinaryView`, typed builders
  (`Int8Builder`, `Int16Builder`, `Int32Builder`, `Int64Builder`, `UInt8Builder`, `UInt16Builder`,
  `UInt32Builder`, `UInt64Builder`, `Float32Builder`, `Float64Builder`, `BooleanBuilder`,
  `StringBuilder`, `LargeStringBuilder`, `BinaryBuilder`, `FixedSizeBinaryBuilder`) and bulk
  `Array.from_*` constructors
- **Compute Kernels:** `sum_i64`, `sum_i64_view`, `sum_i32`, `sum_i32_view`,
  `sum_i32_wrapping_view`, `sum_f64`, `sum_f64_view`, `min_i64_view`, `max_i64_view`,
  `gt_i64_view`, `ge_i64_view`, `lt_i64_view`, `eq_i64_view`, `gt_f64_view`, `filter_sum_i64_view`, `filter_primitive`, `filter_binary`,
  `filter_boolean`, `filter_array`, `filter_batch`, `count_bytes_eq_view`, `total_bytes_len_view`
- **Interoperable Arrow IPC (v5 FlatBuffers):**
  - **Streaming format:** `StreamWriter`, `StreamReader` (`next_batch` owned and `next_layout`
    zero-copy over `[u8]`), `write_stream`, `write_stream_with`, `read_stream`, `read_stream_with`
  - **Bounded streaming:** `StreamEncoder`, `StreamDecoder`, `StreamEvent`, `FramingLimits`
  - **File format (Feather v2):** `FileWriter`, `FileReader` (`num_batches`, `read_batch`,
    `read_batch_layout`), `write_file`, `write_file_with`, `read_file`, `read_file_with`
  - **Options:** `IpcWriteOptions` (`alignment: 8 | 64` (other values coerce to `8`),
    `compression: .None | .Lz4Frame | .Zstd`),
    `IpcReadOptions` (`max_message_bytes`, `max_decompressed_bytes`)

## Scope & Limitations

- **Supported endianness:** Little-endian Arrow IPC (`Endianness.Little`) only; big-endian schemas
  fail closed with `Error.UnsupportedType`.
- **Omitted Arrow types:** `Float16`, `Decimal256`, `Interval`, `Map`, `Union` (dense/sparse),
  `RunEndEncoded`, and `Utf8View` / `BinaryView` / `ListView` / `LargeListView` fail closed with
  `Error.UnsupportedType`; `Tensor` and `SparseTensor` IPC messages fail closed with
  `Error.InvalidHeader`.
- **Zero-copy `BatchLayout`:** Applies to uncompressed flat columns; typed view accessors are
  `primitive_view`, `bool_view`, and `binary_view` (there is no `fixed_size_binary_view` or
  `null_view` — `FixedSizeBinary` and `Null` columns are exposed via `column_span`). Compressed or
  nested/dictionary batches use owned `next_batch` / `read_batch`.
- **Delta dictionaries:** `isDelta: true` concatenation onto an existing dictionary supports
  primitive, boolean, fixed-size binary, and binary/UTF-8 (including large) dictionary values;
  concatenating `Null` or nested (including dictionary-valued) values fails closed with
  `Error.UnsupportedType`.
- **Compute scope:** Provides core scan, reduction, predicate, and filter kernels for flat
  columns. `filter_array` and `filter_batch` support `Null`, `Boolean`, fixed-width primitive, and
  variable-size binary/UTF-8 (`BinaryArray`) columns; `FixedSizeBinary`, nested, and dictionary
  columns fail closed with `Error.UnsupportedType`. Hash joins and sorting are outside this package.

## Drainable IPC

`StreamEncoder.start(move schema, options, limits, mut out)` appends a schema frame.
For each batch, call `encoder.write_batch_into(batch, mut out)`. Hand `out.view_of()` to
whatever stores or sends the bytes, then clear `out` before writing the next frame.
`encoder.finish_into(mut out)` consumes the encoder and appends the explicit end marker.
The encoder retains the schema but no output or compression buffers between calls. The
caller owns the output and can also choose to accumulate it.

`StreamDecoder.new(limits)` accepts arbitrary chunks through `decoder.push(chunk)`. The
return value is `(consumed, event)`; handle at most one `.Schema(schema)`, `.Batch(batch)`,
`.End`, or `.NeedMore` per call. Submit any unconsumed suffix before getting a new chunk.
Schema and batch events own their data and outlive the input chunk. The decoder keeps
only the schema and in-progress wire frame, and releases frame storage after each schema or batch event.
Call `decoder.finish()` at input EOF: success requires an explicit `.End`, and supplying
nonempty bytes after `.End` is an error. A decoding error invalidates the decoder; use a
new decoder for a new stream.

`FramingLimits` caps padded metadata, the full wire frame (prefix, metadata and body
padding), decoded column bytes per batch, and encoder LZ4 scratch. The encoder checks
conservative metadata and wire size bounds, including the possibility that compression
falls back to raw bytes, so it can reject a frame whose actual encoding might have fit.
The decoder checks wire lengths before buffering; it checks uncompressed decoded sizes
from metadata, or LZ4 decoded sizes from the body prefixes before materializing any
column. These are per-frame budgets, not a total allocator or stream length limit.

The bounded path supports flat schemas and `.None` / `.Lz4Frame`. It rejects dictionaries
with `Error.UnsupportedDictionary`, nested types with `Error.UnsupportedType`, and
ZSTD with `Error.UnsupportedCompression`. Use the existing stream or file APIs for
those features.

## Gather rows

`take_array(array, indices, TakeLimits {})` and `take_batch(batch, indices, TakeLimits {})`
select rows in index order, preserving duplicates, types, and validity. They support flat
columns (including `Null` and fixed-size binary) and dictionary keys; dictionary values
are copied as a unit. List, fixed-size list, and struct columns fail with
`Error.UnsupportedType`. An invalid index, including on a zero-column batch, fails with
`Error.OutOfBounds`.

`TakeLimits.max_output_bytes` is shared across all output columns of `take_batch`. It
charges array buffers (including validity and variable-width offsets), copied column
metadata such as timezones, and retained dictionary values. Repeating a valid
variable-width value charges its payload each time. The budget excludes the batch's
copied schema and container overhead.
