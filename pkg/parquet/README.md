# parquet

Pure-Blood Apache Parquet columnar reader and writer (`namespace parquet`) with Thrift
TCompactProtocol metadata coding, row-group statistics pruning, and bounded allocation guards.

**Status:** early (alpha) · `caps: []` (no host I/O) · zero `unsafe` · zero FFI

## Reading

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

Other reader entry points over `[u8]`:

- `parquet.read_metadata_slice(file)` — validates header/trailer `PAR1` magic and parses the Thrift footer without reading data pages.
- `parquet.sum_column_slice(file, meta, col_idx)` — exact 128-bit signed sum (`I128`), non-null count, and null count for `INT32` / `INT64` columns.
- `parquet.stats_column_slice(file, meta, col_idx)` — exact count, nulls, and min/max across `INT32`, `INT64`, `DOUBLE`, and `BYTE_ARRAY` columns.
- `parquet.row_group_can_match(meta, rg_idx, preds)` / `parquet.stats_can_match(st, num_rows, leaf, pred)` — conservative row-group pruning checks.

For unsigned integer columns, sums and comparisons use the full unsigned value.
Integer predicate literals are signed 64-bit values. For non-null unsigned values,
`uint_bounds` holds the exact inclusive `(min, max)` pair as `Option<(u64, u64)>`.
`int_bounds` is also populated as `.Some((min, max))` when both bounds fit in `i64`.
`FilterSumResult.sums` stores `Vec<Option<I128>>`, with `.None` when no non-null row matched.

## Writing

`parquet.Writer` writes flat format-version-1 Parquet files (`DataPageV1`) with zero capabilities,
so it works in memory, streamed across row groups, and on `wasm32`. Each `write_row_group` and
`finish` appends to a caller-supplied `Vec<u8>` while tracking exact cumulative file offsets; drain
and `clear()` the buffer between calls to stream large files with bounded memory, or call
`parquet.encode` for a single row group.

```blood
fn encode_orders() -> Vec<u8> fails { parquet.Writer.Error } {
    let schema: Vec<parquet.Field> = [
        parquet.Field { name: "id", column_type: .Int64 },
        parquet.Field { name: "region", column_type: .String, nullable: true },
        parquet.Field { name: "cents", column_type: .Decimal64 { precision: 12, scale: 2 } },
    ]
    let opts = parquet.Writer.Options { codec: .Zstd, page_crc: true }
    let w = parquet.Writer.new(schema, opts)?
    w.push_metadata("producer", .Some("orders"))?
    let cols: Vec<parquet.Column> = [
        parquet.Column { values: .Int64([1, 2, 3]) },
        parquet.Column { values: .String(["us", "", "eu"]), valid: .Some([true, false, true]) },
        parquet.Column { values: .Int64([1250, 0, 9900]) },
    ]
    let out: Vec<u8> = []
    w.write_row_group(cols, mut out)?
    w.finish(mut out)?
    out
}
```

Writer capabilities and limits:

- **Schema:** flat `REQUIRED` and `OPTIONAL` columns with unique non-empty names, optional `field_id`, per-column `codec` and `dictionary` overrides, file-level `key_value_metadata`, and `created_by` (default `"blood parquet"`).
- **Physical types:** `BOOLEAN`, `INT32`, `INT64`, `FLOAT`, `DOUBLE`, `BYTE_ARRAY`, `FIXED_LEN_BYTE_ARRAY(len)` (deprecated `INT96` is omitted).
- **Logical types:** `STRING`, `INTEGER` (`Int8`..`Int64`, `Uint8`..`Uint64`), `DATE`, `TIME` (`Millis`/`Micros`/`Nanos`, `utc`), `TIMESTAMP` (`Millis`/`Micros`/`Nanos`, `utc`), `DECIMAL` (`Decimal32`, `Decimal64`, `DecimalFixed` with `len` in `1..=1024`), `UUID`, `JSON`, `BSON`, plus unannotated `Binary` and `FixedBinary`. Emits both `LogicalType` and compatible `ConvertedType` annotations.
- **Encodings & pages:** `DataPageV1`, `PLAIN` (including LSB-first `BOOLEAN`), RLE/bit-packed hybrid definition levels, and `PLAIN` dictionary pages + `RLE_DICTIONARY` data pages (bit-exact float keying) with automatic fallback to `PLAIN` when a column chunk exceeds `max_dictionary_bytes` or `max_dictionary_entries`. Splits pages at `max_page_bytes` (capped at `MAX_PAGE_BYTES` and `MAX_PAGE_VALUES`). Optional IEEE CRC-32 (`page_crc`) over compressed page payloads.
- **Compression:** `Uncompressed`, `Snappy` (raw block via `pkg/snappy`), `Gzip` (`std.compress.gzip`), and `Zstd` (`std.compress.zstd`), reusing lazily allocated scratch buffers across pages.
- **Statistics:** emits `ColumnOrder.TYPE_ORDER`, `null_count`, and modern `min_value`/`max_value` (with `is_min_value_exact`/`is_max_value_exact`), including unsigned integer ordering, unsigned lexicographic byte ordering, signed big-endian two's-complement ordering for `DecimalFixed`, and IEEE-754 float handling (`NaN` skipped; `min` `+0.0 -> -0.0`, `max` `-0.0 -> +0.0`). Byte-array bounds longer than `max_statistics_bytes` are omitted rather than truncated.
- **Not yet in the writer:** nested `LIST`/`MAP`/`STRUCT` or `REPEATED` columns, `DataPageV2`, `DELTA_*`/`BYTE_STREAM_SPLIT` encodings, Bloom filters, `ColumnIndex`/`OffsetIndex`, modular encryption, and `LZ4`/`BROTLI`/`LZO`.

## Modules

- `thrift.blood` — `Error`, exact two's-complement `I128`, allocation bounds (`MAX_THRIFT_DEPTH`, `MAX_FOOTER_BYTES`, `MAX_PAGE_BYTES`, `MAX_RG_ROWS`, `MAX_PAGE_VALUES`, `MAX_LIST_LEN`), and TCompactProtocol cursor/decoder.
- `meta.blood` — Parquet Thrift metadata types (`FileMetaData`, `RowGroup`, `ColumnChunk`, `PageHeader`, `Statistics`, `LeafColumn`) and footer/page-header parsers.
- `snappy.blood` — pure-Blood raw Snappy block decompressor (with 22x expansion-ratio guard) and page codec dispatch reusing `std.compress.zstd` and `std.compress.gzip`.
- `encoding.blood` — selection/null bitsets, RLE/Bit-Packed hybrid decoder, SWAR dictionary-code filter and sum kernels, and `DELTA_BINARY_PACKED` decoder.
- `reader.blood` — pure byte-slice reader (`read_metadata_slice`, `sum_column_slice`, `stats_column_slice`, `filter_sum_slice`), dictionary pushdown, late materialization, and row-group pruning.
- `writer.blood` (and `writer/{thrift,schema,encode,stats,page}.blood`) — streaming and one-shot flat Parquet writer (`Writer`, `Writer.Options`, `Writer.Error`, `Field`, `ColumnType`, `TimeUnit`, `Column`, `Column.Values`, `encode`).
- `arrow_writer.blood` (and `arrow_writer/{thrift_write,footer,levels,nested,page,stats}.blood`, `decimal.blood`) — drainable Arrow-to-Parquet writer (`ArrowWriter`, `ArrowWriter.Options`, `ArrowWriter.Codec`) supporting `arrow.Schema`/`arrow.RecordBatch`, standard 3-level annotated `LIST` and `STRUCT` nesting, `Decimal128`, `Date32`, `Timestamp`, NaN counts, and `Uncompressed`/`Snappy`/`Zstd`.
- `reader/{range,projection,materialize,nested,nested_page}.blood` — positioned range-read Parquet scanner (`footer_range`, `read_footer`, `plan_row_group`, `RowGroupReader`, `RowGroupScratch`, `ScanLimits`, `ByteRange`) with bounded scratch reuse, bitmap-selected PLAIN byte-array decoding, zero-copy single-page fixed-width PLAIN handoff, and nested Arrow materialization.

### Nested Repetition Scope

Nested metadata parsing accepts standard Parquet 3-level annotated `LIST`/`MAP` groups (plus legacy 2-level annotated `LIST` reads) and `STRUCT` groups. Positioned Arrow reading and `ArrowWriter` support `STRUCT` and annotated `LIST` groups (`ArrowWriter` does not emit `MAP` groups, and positioned projection requires omitting `MAP` leaves—projecting a `MAP` leaf fails closed with `Error.UnsupportedSchema`). Standalone bare unannotated `REPEATED` fields outside an annotated `LIST` or `MAP` group are intentionally rejected fail-closed (`Error.UnsupportedSchema` during metadata parsing in `meta.blood`, and rejected during projection in `reader/projection.blood`).

## Supported vs Missing (Reader)

| Area | Supported | Missing |
|---|---|---|
| Direction | Read (`[u8]` slices and positioned range-read scanner `footer_range` / `read_footer` / `plan_row_group` / `RowGroupReader`); write via `Writer` and `ArrowWriter` | Direct host file I/O (`caps: []`; callers supply byte ranges via `std.sys.Fs` or object storage) |
| Pages | Parquet V1 (`DataPage`) and V2 (`DataPageV2`), flat and nested (`STRUCT` and annotated `LIST` via positioned Arrow reader) | External `file_path` chunks, `MAP` materialization, bare unannotated `REPEATED` fields |
| Metadata | Thrift TCompactProtocol footer and page headers, `FileMetaData.column_orders` | Bloom filters, Parquet `ColumnIndex` / `OffsetIndex` |
| Repetition | Byte-slice reader: `REQUIRED` and `OPTIONAL`; positioned Arrow reader & `ArrowWriter`: `REQUIRED`, `OPTIONAL`, `STRUCT`, and annotated `LIST` groups (metadata parsing accepts `MAP` groups, but `ArrowWriter` does not emit them and positioned projection rejects `MAP` leaves) | Standalone bare unannotated `REPEATED` fields (intentionally rejected fail-closed), `MAP` read/write materialization |
| Physical types | Byte-slice reader: `INT32`, `INT64`, `DOUBLE`, `BYTE_ARRAY` (sums over `INT32`/`INT64` into `I128`); positioned Arrow reader: `BOOLEAN`, `INT32`, `INT64`, `FLOAT`, `DOUBLE`, `BYTE_ARRAY`, and `DECIMAL` (`Decimal128` over `INT32`, `INT64`, `BYTE_ARRAY`, `FIXED_LEN_BYTE_ARRAY(1..=16)`) | `INT96`, non-decimal `FIXED_LEN_BYTE_ARRAY`, unsigned integer projection in positioned Arrow reader |
| Encodings | `PLAIN`, `PLAIN_DICTIONARY`, `RLE_DICTIONARY`, `RLE` and legacy `BIT_PACKED` def levels, `DELTA_BINARY_PACKED` (`INT32`/`INT64`) | `DELTA_LENGTH_BYTE_ARRAY`, `DELTA_BYTE_ARRAY`, `BYTE_STREAM_SPLIT` |
| Compression | `UNCOMPRESSED`, `SNAPPY`, `ZSTD` (`std.compress.zstd`), `GZIP` (`std.compress.gzip`) | `LZ4`, `LZ4_RAW`, `BROTLI`, `LZO` |
| Statistics pruning | Row-group min/max pruning (requires `TYPE_DEFINED_ORDER` and modern `min_value`/`max_value`; signed integers, finite `DOUBLE` excluding `!=`, and lexicographic `BYTE_ARRAY`; skips unsigned integers and `DECIMAL`/`INTERVAL`/`UUID`; NaN-safe; prunes empty/all-null row groups) plus exported `stats_can_match` helper | Automatic per-page statistics pruning, unsigned min/max pruning |
| Integrity & security | Bounded Thrift nesting, footer/page/list/row-group size limits, expansion-ratio guard, duplicate-dictionary and signed-zero handling | Page CRC verification on read, modular encryption |
| Query API | Byte-slice metadata inspection, exact `sum`, exact `stats`, predicate `filter_sum`; positioned Arrow `RecordBatch` materialization (`RowGroupReader` / `RowGroupScratch`) | Byte-slice nested column-vector materialization |
