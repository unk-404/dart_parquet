# parquet

A pure Dart Apache Parquet reader and writer for the Dart VM and the Web.

![Benchmarks: Dart JIT/AOT vs Rust](assets/benchmarks.svg)

`parquet` reads and writes Parquet files without native libraries or FFI. It
supports the Dart VM, dart2js and dart2wasm, with in-memory bytes, native files,
OPFS, IndexedDB, browser `Blob`/`File` and HTTP Range sources.

## v3 queries and Dart I/O

Use `Parquet` for in-memory encode/decode and for opening typed file or range inputs.
The query below only returns `label` and stops after 100 matching rows.
Column paths consist of segments, so `field('a.b')` and `field('a').child('b')` can address different fields.

```dart
import 'dart:io';
import 'package:parquet/io.dart';

Future<List<String?>> labels(File file) async {
  final label = field('label');
  final reader = await Parquet.open(file.asParquetInput());
  try {
    return await reader.scan(columns: [label], where: field('id').gt(10), limit: 100)
        .rows((row) => row.nullableString(label)).toList();
  } finally {
    await reader.close();
  }
}
```

`ParquetSyncInput.bytes` and `Parquet.openSync` support repeated synchronous scans. `batches()` yields bounded record batches; `collect()` materializes the result. `ParquetInput.spool(stream, maxBytes: ...)` makes a non-seekable stream available once its footer arrives. VM file adapters own the handles they open. `ParquetIo.inputFromHandle` borrows an existing file handle and requires exclusive use of its cursor.

`Parquet.writer(ParquetOutput.toSink(sink), schema: schema)` accepts `writeBatch`, `writeRowGroup` and `writeRows`. Use `RowAdapter<T>.define` to map Dart records or classes to flat fields; nested tables can be written with `writeBatch`. Call `finish()` to deliver the footer or `abort()` after a failed write. A borrowed sink stays with its caller; a file output closes on completion. `storeIncompressiblePages` lets V2 pages store raw values when compression provides no size benefit. Existing writer options retain their previous default layout.


For flat projections, a scan can prune disjoint data pages using the predicate
column index and each selected column's own offset index. Equality and membership
queries also consult supported Bloom filters. A dictionary page is fetched once
per selected column. Missing or unsupported indexes fall back to full decoding.

Import `web.dart` for typed Blob, OPFS and IndexedDB adapters.
`format.dart` exposes wire metadata and page headers. `advanced.dart` includes
physical row groups, file strategies and writer checkpoints. The v0.2 symbols
used in the older examples below are available from `package:parquet/compat.dart`.

## Requirements

- Dart SDK 3.13.5 or newer.
- Native I/O uses `dart:io`; browser I/O uses `dart:js_interop`.

## Installation

For the v3 source preview, clone this branch and run `dart pub get`. Its
`pubspec_overrides.yaml` pins the five cooperating source revisions. Applications
testing the Git preview must put those same overrides in their root package.

## Quick start

### Read a file

```dart
import 'dart:io';

import 'package:parquet/compat.dart';

void main() {
  final reader = ParquetReader.fromBytes(File('data.parquet').readAsBytesSync());
  final table = reader.readTableSync();

  final id = table['id'] as Int64Column;
  final name = table['name'] as BinaryColumn;
  print(id.getInt(0));
  print(name.getString(0));
}
```

### Write a file

```dart
final table = reader.readTableSync();
final bytes = writeParquetTable(
  table,
  options: const ParquetWriterOptions(
    compression: CompressionType.zstd,
  ),
);
File('out.parquet').writeAsBytesSync(bytes);
```

To write directly to a native path or Web OPFS:

```dart
await writeParquetTableToFile(table, 'out.parquet');
```

## Reading

Column projection, including nested paths:

```dart
final table = reader.readTableSync(columns: ['id', 'profile.name']);
```

Per-row-group streaming:

```dart
await for (final group in reader.readRowGroups(columns: ['id', 'name'])) {
  print(group.numRows);
}
```

Statistics and predicate pruning:

```dart
final filtered = reader.readTableSync(
  predicate: ColumnPredicate('id', FilterOperator.gtEq, 100),
);
```

Parallel row-group decoding for in-memory sources on the VM:

```dart
final table = await ParquetReader.fromBytes(
  bytes,
  options: const ParquetReaderOptions(parallelism: 4),
).readTable();
```

Synchronous methods always execute on the calling isolate.

### Batches

```dart
final batch = reader.readBatchSync(0);

await for (final batch in reader.readBatches()) {
  print(batch.numRows);
}
```

`RecordBatch.columns` is a list of `ColumnVector` (the same zero-copy
`ParquetColumn` vectors), and `batch.toTable()` does not copy them.

## Writing

```dart
final writer = ParquetWriter(
  schema: table.schema,
  options: const ParquetWriterOptions(
    compression: CompressionType.snappy,
    dataPageVersion: 2,
    writePageIndex: true,
    writeBloomFilter: true,
    writeCrc: true,
  ),
);

writer.add(table);            // one row group
final bytes = writer.finish();
```

A flat schema can be created without an existing file:

```dart
final schema = (ParquetSchemaBuilder()
      ..addInt64('id', nullable: false)
      ..addBinary('name', utf8: true)
      ..addFloat64('score'))
    .build();
```

Nested schemas can be written from an existing `ParquetSchema`, including one
read from a file.

### Streaming to a file

`ParquetStreamWriter` writes each row group directly to a blit `BlitFile`
(OPFS on Web), so the complete file is never buffered in memory:

```dart
import 'package:blit/blit.dart';

final file = await blit.open('data.parquet');
final writer = ParquetStreamWriter(table.schema, file);
await writer.add(table);
await writer.add(anotherTable);
await writer.finish(close: true);
```

### Metadata sidecars and resume

`writeFileMetaData` / `readFileMetaData` serialise the footer's
`FileMetaData` without the `PAR1` trailer, so metadata can be stored in a
separate file or two mirrored `.meta` slots:

```dart
final metadata = reader.metadata.fileMetadata;
final sidecar = writeFileMetaData(metadata);
// ...
final restored = readFileMetaData(sidecar);
```

`ParquetWriter.resume` continues an existing file from its bytes and metadata:

```dart
final writer = ParquetWriter.resume(existingBytes, restored);
writer.add(newTable);
final bytes = writer.finish();
```

Existing row groups, page indexes, Bloom filters and offsets are preserved;
new row groups use the options passed to `resume`.

## Web

```dart
final source = await openSource('data.parquet'); // or 'opfs://...'
final reader = await ParquetReader.open(source);
final table = await reader.readTable();
await source.close();
```

Browser `Blob`/`File`:

```dart
final source = await openBlobSource(blob);
final reader = await ParquetReader.open(source);
```

IndexedDB is available as an explicit async fallback:

```dart
final source = await openSource('idb://data.parquet');
```

On the Web, `readTable` stays on the current event loop. Native mmap and
worker-pool sources are not available.

## I/O

The reader accepts any `ParquetSource` or `SyncParquetSource`. Built-in
adapters include:

- `MemorySource`
- native files (`dart:io`)
- blit `BlitFile`: native, OPFS, Blob and IndexedDB
- `HttpRangeSource` for callback-based HTTP range requests
- native `MmapSource` and `ParallelBytesFileSource`

Path-based helpers:

```dart
final source = await openSource('data.parquet');
final source = await openSourceWithStrategy(
  'data.parquet',
  strategy: IoStrategy.mmap,
);
```

## Supported data

| Item | Support |
|---|---|
| Physical types | BOOLEAN, INT32, INT64, INT96, FLOAT, DOUBLE, BYTE_ARRAY, FIXED_LEN_BYTE_ARRAY |
| Logical types | string, decimal, date/time/timestamp, integer, enum, JSON, BSON, UUID, float16, LIST/MAP, VARIANT |
| Pages | data page v1/v2, dictionary pages |
| Compression | uncompressed, Snappy, Gzip, LZO, Brotli, Zstd, LZ4_RAW; legacy LZ4 read |
| Encodings | PLAIN, dictionary/RLE, DELTA_*, BYTE_STREAM_SPLIT, ALP; PLAIN/dictionary/ALP write |
| Schemas | arbitrary LIST/STRUCT/MAP nesting, legacy lists, bare repeated fields, map without value |
| Metadata | statistics, page indexes, Bloom filters, CRC32 |
| Variant | unshredded + shredded read (primitive/object/array); unshredded write |
| CDC | `_change_type` / `_commit_version` / `_commit_timestamp` typed helpers |

Encrypted files and geospatial codecs are reserved extension points: metadata is
preserved and unsupported access returns a typed
`ParquetUnsupportedFeatureException`. Shredded VARIANT schemas are read but are
rejected for writing until typed-value shredding is implemented.

## Benchmarks

The chart compares Dart JIT, Dart AOT and Rust (arrow-rs `parquet`) on the same
fixtures and operations: full scans, projection, nested data, metadata parsing,
writes and multi-isolate/multi-thread variants. The harness lives in
[`benchmark/`](benchmark/); the Rust counterpart is in
[`benchmark/rust`](benchmark/rust) and is pinned to `parquet = "=60.0.0"`.

v0.2.0 adds Variant/ALP/CDC support, arbitrary Dremel nesting, a `RecordBatch`
streaming API, crash-safe stream resume, persistent worker pools and multi-page
zero-copy fast paths. Small-table writer defaults remain byte-compatible with
v0.1.3.

## Development

```sh
dart analyze
dart format --set-exit-if-changed .
dart test -j 4
```

Chrome and Wasm tests run in CI. The Rust benchmark is built and run with:

```sh
cargo build --release --locked --manifest-path benchmark/rust/Cargo.toml
benchmark/rust/target/release/parquet-bench --jsonl rust.jsonl
```

## License

MIT. See [LICENSE](LICENSE) and [NOTICE](NOTICE).

