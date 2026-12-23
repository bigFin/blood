# parquet

Pure-Blood Apache Parquet reader and drainable writer (`namespace parquet`) with Thrift
TCompactProtocol metadata decoding, row-group statistics pruning, and bounded allocation guards.

**Status:** early (alpha) · `caps: []` (no host I/O) · zero `unsafe` · zero FFI · promoted from
the Blood Parquet benchmark reader

## Byte-slice queries

Callers supply the file bytes as a `[u8]` slice (for example, read or memory-mapped via
`std.sys.Fs` in the calling application). Only the requested columns' chunks are decoded.

```blood
fn sum_price_for_region(file: [u8], region_id: i64) -> parquet.FilterSumResult fails { parquet.Error } {
    let meta = parquet.read_metadata_slice(file)?
    let region_col = parquet.find_column(meta, "region")?
    let price_col = parquet.find_column(meta, "price")?
    let preds: Vec<parquet.Predicate> = Vec.new()
    preds.push(parquet.Predicate {
        col_index: region_col,
        op: .Eq,
        value: .Int { v: region_id },
    })
    let sum_cols: Vec<u64> = Vec.new()
    sum_cols.push(price_col)
    parquet.filter_sum_slice(file, meta, preds, sum_cols)?
}
```

Other entry points over `[u8]`:

- `parquet.read_metadata_slice(file)` — validates header/trailer `PAR1` magic and parses the Thrift footer without reading data pages.
- `parquet.sum_column_slice(file, meta, col_idx)` — exact 128-bit signed sum (`I128`), non-null count, and null count for `INT32` / `INT64` columns.
- `parquet.stats_column_slice(file, meta, col_idx)` — exact count, nulls, and min/max across `INT32`, `INT64`, `DOUBLE`, and `BYTE_ARRAY` columns.
- `parquet.row_group_can_match(meta, rg_idx, preds)` / `parquet.stats_can_match(st, num_rows, leaf, pred)` — conservative row-group pruning checks.

For unsigned integer columns, sums and comparisons use the full unsigned value.
Integer predicate literals are signed 64-bit values. For non-null unsigned values,
`has_uint` marks exact `min_uint` and `max_uint` bounds. The signed fields
`min_int` and `max_int` are also available (`has_int`) when both bounds fit in `i64`.

## Positioned reads into Arrow

1. Read the first four and last eight bytes of the object. Call
   `parquet.footer_range(file_size, trailer)`, fetch that exact range, and call
   `parquet.read_footer(header, footer_bytes, range)`. Use the same object version for
   every read (for example, pass the same ETag to conditional range requests).
2. Use `row_group_can_match` to skip groups using footer statistics, then call
   `plan_row_group(meta, range, group, columns)` for each remaining group. Columns
   are leaf indices in output order; duplicate indices are rejected. Planning checks
   for chunk overlap using metadata only, including against chunks in other groups.
3. Create a `RowGroupReader` with `ScanLimits {}` or tighter limits. Fetch each
   `next_range()` and feed its exact bytes to `push_range`. Requests may repeat a
   page offset with a longer prefix to complete its header. They stay inside projected
   chunks and before the footer. After the last request, consume the reader with
   `RowGroupReader.finish(move reader)` for an owned `arrow.RecordBatch`. An empty
   projection keeps the row count without requesting any pages.

A `ByteRange` is an absolute byte offset and length. No I/O is performed by this
package, and it does not retain the supplied bytes. A mismatched or short response
can be retried; malformed file bytes or a limit failure invalidate the reader.

The positioned reader supports flat required or nullable `INT64` (unannotated or
signed 64-bit integer), `DOUBLE`, `BOOLEAN`, and `BYTE_ARRAY`. Modern STRING and
legacy UTF8 annotations map to Arrow Utf8 and are validated; unannotated byte arrays
map to Binary. Other projected annotations are rejected, not silently reinterpreted.
It handles V1 and V2 pages, PLAIN values, RLE Boolean values, and dictionary values
for the non-Boolean types. It does not filter individual rows.

Limits cover rows, projected columns, pages, header prefix length, compressed and
uncompressed bytes per page, values per page, decoded dictionary buffers, and
Arrow value, offset, and validity bytes across the batch. Each expanded dictionary
value counts against the Arrow output budget. These are logical limits, not a cap
on allocator or codec overhead. Metadata parsing uses its own footer limits.

## Drainable writes from Arrow

Give the writer an Arrow schema and append one matching RecordBatch per row group. The writer emits
V1 PLAIN pages, either uncompressed or with raw Snappy blocks. It supports flat required and optional
`Int64`, `Float64`, `Boolean`, `Utf8`, and `Binary` fields. It preserves field names, types, and nullability, but
not custom Arrow metadata. A matching zero-row batch is a no-op; finish immediately to write a
schema-only file. At least one named column is required, and column names must be distinct.

The caller owns the output buffer and the I/O. Drain the bytes written by each successful call to the
same sink in order, then clear or replace the buffer. Offsets are measured from the leading `PAR1`, not
from the current length of the output buffer.

```blood
let out = std.bytes.Bytes.new()
let writer = parquet.Writer.new(move schema, parquet.Writer.Options { codec: .Snappy }, mut out)?
// Send out.view_of() to the sink, then out.clear().
writer.write_row_group(batch, mut out)?
// Send out.view_of() to the sink, then out.clear().
writer.finish(mut out)?
// Send the final footer and trailer from out.view_of().
```

Pages split at either the row limit or the uncompressed body limit (including definition levels).
If a large Snappy page would exceed the package’s hard compressed-page limit, the writer retries
with a smaller page.
A single row that cannot fit in a page fails with `SizeLimit`. `max_buffered_bytes` bounds logical
staged row-group data and page buffers, including Snappy's worst-case temporary and output bytes;
`max_footer_bytes` separately bounds the encoded footer. These budgets don't count the caller's batch
and output, allocator overhead or retained capacity, or the codec's fixed-size tables. A failed group
write leaves the writer and output unchanged. If a group exceeds the data budget, pass smaller batches;
if it exhausts the footer budget, finish the current file before starting the next one.

The footer includes type-ordered chunk statistics. Float bounds omit NaNs and normalize zero bounds
to negative zero for the minimum and positive zero for the maximum. Byte-array bounds compare unsigned
bytes and omit length prefixes. Both bounds are omitted for all-null or all-NaN chunks, or when either
byte-array bound is longer than 4096 bytes. Null counts and separate float NaN counts are still written.

DuckDB 1.5.5 does not use the separate NaN counts for pruning. If float columns may contain NaN,
use `read_parquet(path, can_have_nan = true)` with that version to avoid dropping matching rows.
DuckDB 2.0.1 reads the NaN counts and does not need this option.

## Modules

- `thrift.blood` — `Error`, exact two's-complement `I128`, allocation bounds (`MAX_THRIFT_DEPTH`, `MAX_FOOTER_BYTES`, `MAX_PAGE_BYTES`, `MAX_RG_ROWS`, `MAX_PAGE_VALUES`, `MAX_LIST_LEN`), and TCompactProtocol cursor/decoder.
- `meta.blood` — Parquet Thrift metadata types (`FileMetaData`, `RowGroup`, `ColumnChunk`, `PageHeader`, `Statistics`, `LeafColumn`) and footer/page-header parsers.
- `snappy.blood` — pure-Blood raw Snappy block decompressor (with 22x expansion-ratio guard) and page codec dispatch reusing `std.compress.zstd` and `std.compress.gzip`.
- `encoding.blood` — selection/null bitsets, RLE/Bit-Packed hybrid decoder, SWAR dictionary-code filter and sum kernels, and `DELTA_BINARY_PACKED` decoder.
- `reader/range.blood` and `reader/materialize.blood` — positioned scans and flat Arrow buffers.
- `writer.blood` and `writer/` — drainable Arrow writer, V1 pages, chunk statistics, and footer.
- `thrift_write.blood` — TCompactProtocol encoding primitives.
- `reader.blood` — pure byte-slice reader (`read_metadata_slice`, `sum_column_slice`, `stats_column_slice`, `filter_sum_slice`), dictionary pushdown, late materialization, and row-group pruning.

## Supported vs Missing

| Area | Supported | Missing |
|---|---|---|
| Direction | Byte-slice and positioned reads; drainable flat Arrow writes | Built-in file or object-store I/O |
| Pages | Flat Parquet V1 (`DataPage`) and V2 (`DataPageV2`) | Nested schemas, `REPEATED` columns, external `file_path` chunks |
| Metadata | Thrift TCompactProtocol footer and page headers, `FileMetaData.column_orders` | Bloom filters, Parquet `ColumnIndex` / `OffsetIndex` |
| Repetition | `REQUIRED` and `OPTIONAL` (definition-level null bitmaps) | Repetition levels (`REPEATED`) |
| Physical types | `INT32`, `INT64`, `DOUBLE`, `BYTE_ARRAY`, `BOOLEAN` (positioned only); integer sums into `I128` | `FLOAT`, `INT96`, `FIXED_LEN_BYTE_ARRAY`, `DECIMAL` decoding |
| Encodings | `PLAIN`, `PLAIN_DICTIONARY`, `RLE_DICTIONARY`, `RLE` and legacy `BIT_PACKED` def levels, `DELTA_BINARY_PACKED` (`INT32`/`INT64`) | `DELTA_LENGTH_BYTE_ARRAY`, `DELTA_BYTE_ARRAY`, `BYTE_STREAM_SPLIT` |
| Compression | `UNCOMPRESSED`, `SNAPPY`, `ZSTD` (`std.compress.zstd`), `GZIP` (`std.compress.gzip`) | `LZ4`, `LZ4_RAW`, `BROTLI`, `LZO` |
| Statistics pruning | Row-group min/max pruning (requires `TYPE_DEFINED_ORDER` and modern `min_value`/`max_value`; signed integers, finite `DOUBLE` excluding `!=`, and lexicographic `BYTE_ARRAY`; skips unsigned integers and `DECIMAL`/`INTERVAL`/`UUID`; NaN-safe; prunes empty/all-null row groups) plus exported `stats_can_match` helper | Automatic per-page statistics pruning, unsigned min/max pruning |
| Integrity & security | Bounded Thrift nesting, footer/page/list/row-group size limits, expansion-ratio guard, duplicate-dictionary and signed-zero handling | Page CRC verification, modular encryption |
| Query API | Metadata inspection, exact `sum`, exact `stats`, predicate `filter_sum`, projected Arrow batches | Row filtering within Arrow batches |
