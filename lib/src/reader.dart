/// High-level Parquet reader.
library;

import 'dart:async';
import 'dart:convert' show utf8;
import 'dart:typed_data';

import 'column/page_reader.dart';
import 'column/column_builder.dart';
import 'format/footer.dart';
import 'format/logical_type.dart' show TimeUnit, TimestampLogicalType;
import 'io/source.dart';
import 'metadata/metadata.dart';
import 'parallel/isolate_runner.dart';
import 'predicate/predicate.dart';
import 'schema/projection.dart';
import 'table/column.dart';
import 'table/nested_assembler.dart';
import 'table/record_batch.dart';
import 'table/selection.dart';
import 'table/table.dart';
import 'feature.dart';
import 'table/table_concat.dart';
import 'util/errors.dart';
import 'util/bytes.dart' show Bytes;
import 'parallel/worker_pool.dart';

part 'scan.dart';
part 'indexed_scan.dart';

/// Predicate over row-group metadata used for statistics pruning.
typedef RowGroupFilter = bool Function(RowGroupMetaData rowGroup);

/// Options for opening/reading.
final class ParquetReaderOptions {
  const ParquetReaderOptions({
    this.columns,
    this.maxRows,
    this.rowGroupFilter,
    this.predicate,
    this.parallelism,
    this.verifyCrc = false,
  });

  /// Top-level column projection; null means all columns.
  final List<String>? columns;

  /// Optional row limit for [ParquetReader.readTable].
  final int? maxRows;

  /// Optional row-group pruning callback. Returning `false` skips the group
  /// before any page or column chunk is read.
  final RowGroupFilter? rowGroupFilter;

  /// Optional typed predicate. It prunes row groups via statistics and then
  /// filters decoded rows (flat tables in v0.1.2).
  final ParquetPredicate? predicate;

  /// Isolate workers for async memory-source reads.
  ///
  /// `null` selects `auto` on the VM (up to 8 workers, only for multi-row-group
  /// buffers >= 1 MiB), `1` forces the current isolate, and `N > 1` uses up to
  /// N workers. Web always stays on the current event loop. Sync methods never
  /// use isolates.
  final int? parallelism;

  /// Verify page-header CRC32 values when present.
  final bool verifyCrc;
}

/// Read-only Parquet reader.
///
/// Use [fromBytes] for a synchronous in-memory reader, or [open] for a
/// [ParquetSource] (native file, OPFS, Blob, HTTP Range).
final class ParquetReader {
  ParquetReader._(
    this.metadata,
    this._sync,
    this._async,
    this.options, {
    this._bytes,
  }) : schema = metadata.schema;

  final ParquetMetadata metadata;
  final ParquetSchema schema;
  final SyncParquetSource? _sync;
  final ParquetSource? _async;
  final ParquetReaderOptions options;
  final Uint8List? _bytes;

  int get numRowGroups => metadata.numRowGroups;
  int get numRows => metadata.numRows;
  int get version => metadata.version;
  String? get createdBy => metadata.createdBy;

  /// Metadata cache for immutable in-memory buffers.
  ///
  /// Parquet footers are often read repeatedly. The cache is keyed by the
  /// backing [ByteBuffer] and is weak, so a buffer can be collected normally.
  /// Call [clearMetadataCache] if a buffer is mutated in place and must be
  /// parsed again.
  static Expando<ParquetMetadata> _metadataCache = Expando<ParquetMetadata>(
    'parquet.metadata',
  );

  /// Drops all cached in-memory metadata.
  static void clearMetadataCache() {
    _metadataCache = Expando<ParquetMetadata>('parquet.metadata');
  }

  /// Reads a footer from an in-memory buffer.
  ///
  /// The buffer is treated as immutable while readers may reference it; this
  /// is required by the zero-copy column views. Repeated calls with the same
  /// backing buffer reuse the parsed metadata.
  factory ParquetReader.fromBytes(
    Uint8List bytes, {
    ParquetReaderOptions options = const ParquetReaderOptions(),
  }) {
    final source = MemorySource.fromUint8List(bytes);
    final cached = _metadataCache[bytes];
    if (cached != null) {
      return ParquetReader._(cached, source, null, options, bytes: bytes);
    }
    final footer = _readFooterSync(source);
    final metadata = ParquetMetadata.fromFileMetaData(footer.fileMetadata);
    _metadataCache[bytes] = metadata;
    return ParquetReader._(metadata, source, null, options, bytes: bytes);
  }

  /// Creates a reader over an already-open synchronous source (native file,
  /// mmap, memory).
  factory ParquetReader.fromSyncSource(
    SyncParquetSource source, {
    ParquetReaderOptions options = const ParquetReaderOptions(),
  }) {
    final footer = _readFooterSync(source);
    final metadata = ParquetMetadata.fromFileMetaData(footer.fileMetadata);
    return ParquetReader._(metadata, source, null, options);
  }

  /// Opens an asynchronous source (file, OPFS, Blob, HTTP Range).
  static Future<ParquetReader> open(
    ParquetSource source, {
    ParquetReaderOptions options = const ParquetReaderOptions(),
  }) async {
    final footer = await _readFooterAsync(source);
    final metadata = ParquetMetadata.fromFileMetaData(footer.fileMetadata);
    return ParquetReader._(metadata, null, source, options);
  }

  /// Whether synchronous row-group reads are available.
  bool get supportsSyncReads => _sync != null;

  /// Reads one row group synchronously. Only available for [SyncParquetSource].
  ParquetTable readRowGroupSync(
    int index, {
    List<String>? columns,
    int? maxRows,
  }) {
    final source = _sync;
    if (source == null) {
      throw ParquetUnsupportedException(
        'this reader was opened from an asynchronous source; use '
        'readRowGroup()',
      );
    }
    return _readProjectedSync(
      index,
      projectSchema(schema, columns ?? options.columns),
      maxRows,
    );
  }

  ParquetTable _readProjectedSync(
    int index,
    ProjectedSchema projection,
    int? maxRows,
  ) {
    final source = _sync!;
    final rowGroup = metadata.rowGroup(index);
    final leaves = <int, DecodedColumnChunk>{};
    for (var i = 0; i < projection.sourceColumns.length; i++) {
      final descriptor = projection.sourceColumns[i];
      final chunk = rowGroup.column(descriptor.leafIndex);
      leaves[i] = ColumnChunkReader(
        chunk,
        descriptor,
        verifyCrc: options.verifyCrc,
      ).readSync(source);
    }
    final out = <ParquetColumn>[
      for (final node in projection.schema.root.children)
        buildNodeColumn(node, projection.schema, leaves, rowGroup.numRows),
    ];
    var rows = rowGroup.numRows;
    if (maxRows != null && maxRows < rows) {
      rows = maxRows;
      for (var i = 0; i < out.length; i++) {
        out[i] = sliceColumn(out[i], rows);
      }
    }
    return ParquetTable(schema: projection.schema, columns: out, numRows: rows);
  }

  /// Reads one row group asynchronously.
  Future<ParquetTable> readRowGroup(
    int index, {
    List<String>? columns,
    int? maxRows,
  }) async {
    return _readProjected(
      index,
      projectSchema(schema, columns ?? options.columns),
      maxRows,
    );
  }

  Future<ParquetTable> _readProjected(
    int index,
    ProjectedSchema projection,
    int? maxRows,
  ) async {
    if (_sync != null) return _readProjectedSync(index, projection, maxRows);
    final rowGroup = metadata.rowGroup(index);
    final source = _async!;
    final leaves = <int, DecodedColumnChunk>{};
    final readers = [
      for (final column in projection.sourceColumns)
        ColumnChunkReader(
          rowGroup.column(column.leafIndex),
          column,
          verifyCrc: options.verifyCrc,
        ),
    ];
    if (source is ParquetRangeSource) {
      for (var start = 0; start < readers.length;) {
        final ranges = <ReadRange>[];
        final indices = <int>[];
        var bytes = 0;
        while (start < readers.length && ranges.length < 32) {
          final range = readers[start].range;
          if (range != null &&
              ranges.isNotEmpty &&
              bytes + range.length > (8 << 20)) {
            break;
          }
          if (range == null) {
            leaves[start] = readers[start].decodeEmpty();
          } else {
            ranges.add(range);
            indices.add(start);
            bytes += range.length;
          }
          start++;
        }
        if (ranges.isEmpty) continue;
        final chunks = await source.readRanges(ranges);
        if (chunks.length != ranges.length) {
          throw ParquetEofException('Incomplete batch read');
        }
        for (var i = 0; i < chunks.length; i++) {
          if (chunks[i].length != ranges[i].length) {
            throw ParquetEofException('Short column chunk read');
          }
          leaves[indices[i]] = readers[indices[i]].decode(chunks[i]);
        }
      }
    } else {
      for (var i = 0; i < readers.length; i++) {
        leaves[i] = await readers[i].read(source);
      }
    }
    final out = <ParquetColumn>[
      for (final node in projection.schema.root.children)
        buildNodeColumn(node, projection.schema, leaves, rowGroup.numRows),
    ];
    var rows = rowGroup.numRows;
    if (maxRows != null && maxRows < rows) {
      rows = maxRows;
      for (var i = 0; i < out.length; i++) {
        out[i] = sliceColumn(out[i], rows);
      }
    }
    return ParquetTable(schema: projection.schema, columns: out, numRows: rows);
  }

  /// Reads one row group as a [RecordBatch] synchronously.
  RecordBatch readBatchSync(int index, {List<String>? columns, int? maxRows}) =>
      RecordBatch.fromTable(
        readRowGroupSync(index, columns: columns, maxRows: maxRows),
      );

  /// Reads one row group as a [RecordBatch] asynchronously.
  Future<RecordBatch> readBatch(
    int index, {
    List<String>? columns,
    int? maxRows,
  }) async => RecordBatch.fromTable(
    await readRowGroup(index, columns: columns, maxRows: maxRows),
  );

  /// Streams one [RecordBatch] per row group.
  Stream<RecordBatch> readBatches({
    List<String>? columns,
    int? maxRows,
    RowGroupFilter? rowGroupFilter,
    ParquetPredicate? predicate,
  }) async* {
    await for (final table in readRowGroups(
      columns: columns,
      maxRows: maxRows,
      rowGroupFilter: rowGroupFilter,
      predicate: predicate,
    )) {
      yield RecordBatch.fromTable(table);
    }
  }

  /// Reads all row groups synchronously and concatenates their columns.
  ///
  /// [rowGroupFilter] is applied before any column chunk is read; returning
  /// `false` skips the group entirely.
  ParquetTable readTableSync({
    List<String>? columns,
    int? maxRows,
    RowGroupFilter? rowGroupFilter,
    ParquetPredicate? predicate,
  }) {
    final source = _sync;
    if (source == null) {
      throw ParquetUnsupportedException(
        'this reader was opened from an asynchronous source; use readTable()',
      );
    }
    final typed = predicate ?? options.predicate;
    final rowFilter = rowGroupFilter ?? options.rowGroupFilter;
    final filter = (typed == null && rowFilter == null)
        ? null
        : (RowGroupMetaData group) =>
              (typed?.mayMatch(group) ?? true) &&
              (rowFilter?.call(group) ?? true);
    final projection = projectSchema(schema, columns ?? options.columns);
    final plan = _ScanPlan(schema, projection, typed);
    final tables = <ParquetTable>[];
    var remaining = maxRows ?? options.maxRows;
    for (var i = 0; i < numRowGroups; i++) {
      if (remaining != null && remaining <= 0) break;
      final group = metadata.rowGroup(i);
      if (filter != null && !filter(group)) continue;
      final table = _readProjectedSync(i, plan.physical, remaining);
      tables.add(plan.apply(table));
      if (remaining != null) remaining -= table.numRows;
    }
    return concatTables(projection.schema, tables);
  }

  /// Reads all row groups asynchronously and concatenates their columns.
  Future<ParquetTable> readTable({
    List<String>? columns,
    int? maxRows,
    RowGroupFilter? rowGroupFilter,
    ParquetPredicate? predicate,
  }) async {
    final typed = predicate ?? options.predicate;
    final rowFilter = rowGroupFilter ?? options.rowGroupFilter;
    final filter = (typed == null && rowFilter == null)
        ? null
        : (RowGroupMetaData group) =>
              (typed?.mayMatch(group) ?? true) &&
              (rowFilter?.call(group) ?? true);
    final projection = projectSchema(schema, columns ?? options.columns);
    final plan = _ScanPlan(schema, projection, typed);
    final totalLimit = maxRows ?? options.maxRows;
    final bytes = _bytes;
    final requested = options.parallelism;
    if (bytes != null &&
        totalLimit == null &&
        (requested == null || requested != 1) &&
        numRowGroups > 1 &&
        ((requested != null && requested > 1) || bytes.length >= (1 << 20))) {
      final indices = <int>[
        for (var i = 0; i < numRowGroups; i++)
          if (filter == null || filter(metadata.rowGroup(i))) i,
      ];
      final auto = requested ?? defaultParquetParallelism;
      final workers = auto <= 0 ? defaultParquetParallelism : auto;
      if (indices.length > 1 && workers > 1) {
        return _readTableParallel(
          bytes,
          indices,
          plan,
          workers < indices.length ? workers : indices.length,
        );
      }
    }
    final tables = <ParquetTable>[];
    var remaining = totalLimit;
    for (var i = 0; i < numRowGroups; i++) {
      if (remaining != null && remaining <= 0) break;
      final group = metadata.rowGroup(i);
      if (filter != null && !filter(group)) continue;
      final table = await _readProjected(i, plan.physical, remaining);
      tables.add(plan.apply(table));
      if (remaining != null) remaining -= table.numRows;
    }
    return concatTables(projection.schema, tables);
  }

  Future<ParquetTable> _readTableParallel(
    Uint8List bytes,
    List<int> indices,
    _ScanPlan plan,
    int workers,
  ) async {
    final verifyCrc = options.verifyCrc;
    final leaves = {for (final c in plan.physical.sourceColumns) c.leafIndex};
    final pool = await WorkerPool.start(workers: workers);
    try {
      final tables = <ParquetTable>[];
      for (var start = 0; start < indices.length; start += workers) {
        final end = start + workers < indices.length
            ? start + workers
            : indices.length;
        final batch = await pool.runAll([
          for (var i = start; i < end; i++)
            () {
              final reader = ParquetReader.fromBytes(
                bytes,
                options: ParquetReaderOptions(
                  verifyCrc: verifyCrc,
                  parallelism: 1,
                ),
              );
              return reader._readProjectedSync(
                indices[i],
                projectLeaves(reader.schema, leaves),
                null,
              );
            },
        ]);
        tables.addAll(batch.map(plan.apply));
      }
      return concatTables(plan.output.schema, tables);
    } finally {
      await pool.close();
    }
  }

  /// Streams one table per row group, bounding peak memory to one row group.
  ///
  /// The returned stream is lazy. Each table has the same columns and schema
  /// as [readTable]. [rowGroupFilter] can skip whole groups using statistics
  /// before their pages are fetched.
  Stream<ParquetTable> readRowGroups({
    List<String>? columns,
    int? maxRows,
    RowGroupFilter? rowGroupFilter,
    ParquetPredicate? predicate,
  }) async* {
    final typed = predicate ?? options.predicate;
    final rowFilter = rowGroupFilter ?? options.rowGroupFilter;
    final filter = (typed == null && rowFilter == null)
        ? null
        : (RowGroupMetaData group) =>
              (typed?.mayMatch(group) ?? true) &&
              (rowFilter?.call(group) ?? true);
    final plan = _ScanPlan(
      schema,
      projectSchema(schema, columns ?? options.columns),
      typed,
    );
    var remaining = maxRows ?? options.maxRows;
    for (var i = 0; i < numRowGroups; i++) {
      if (remaining != null && remaining <= 0) break;
      final group = metadata.rowGroup(i);
      if (filter != null && !filter(group)) continue;
      final table = await _readProjected(i, plan.physical, remaining);
      if (remaining != null) remaining -= table.numRows;
      yield plan.apply(table);
    }
  }

  Future<void>? _closing;

  /// Waits for the source to close. All callers observe the same result.
  Future<void> close() => _closing ??= Future.sync(() {
    _sync?.close();
    return _async?.close();
  });
}

Footer _readFooterSync(SyncParquetSource source) {
  final length = source.length;
  if (length < 8) {
    throw ParquetFormatException('file is too short for Parquet: $length');
  }
  final header = source.read(0, 4);
  final magic = String.fromCharCodes(header.asUint8List());
  if (magic == parquetEncryptedMagic) {
    throw ParquetUnsupportedFeatureException(
      ParquetFeature.encryption,
      'encrypted Parquet files (PARE) are not supported',
    );
  }
  if (magic != parquetMagic) {
    throw ParquetFormatException('bad Parquet magic: "$magic"');
  }
  final trailer = source.read(length - 8, 8);
  final footerLength = readFooterLength(trailer);
  if (footerLength <= 0 || footerLength + 8 > length) {
    throw ParquetFormatException('invalid footer length $footerLength');
  }
  final footerBytes = source.read(length - 8 - footerLength, footerLength + 8);
  return parseFooter(footerBytes);
}

Future<Footer> _readFooterAsync(ParquetSource source) async {
  final length = await source.length;
  if (length < 8) {
    throw ParquetFormatException('file is too short for Parquet: $length');
  }
  // A bounded tail read usually contains both the footer and trailer. A local
  // scalar source still reads the exact byte counts with no scan-ahead.
  Bytes? tail;
  late final Bytes header;
  if (source is ParquetRangeSource) {
    final count = length < 16384 ? length : 16384;
    if (count == length) {
      tail = await source.read(0, count);
      header = tail.slice(0, 4);
    } else {
      final pair = await source.readRanges([
        const ReadRange(0, 4),
        ReadRange(length - count, count),
      ]);
      if (pair.length != 2 || pair[0].length != 4 || pair[1].length != count) {
        throw ParquetEofException('Incomplete footer ranges');
      }
      header = pair[0];
      tail = pair[1];
    }
  } else {
    header = await source.read(0, 4);
  }
  final magic = String.fromCharCodes(header.asUint8List());
  if (magic == parquetEncryptedMagic) {
    throw ParquetUnsupportedFeatureException(
      ParquetFeature.encryption,
      'encrypted Parquet files (PARE) are not supported',
    );
  }
  if (magic != parquetMagic) {
    throw ParquetFormatException('bad Parquet magic: "$magic"');
  }
  final trailer =
      tail?.slice(tail.length - 8) ?? await source.read(length - 8, 8);
  final footerLength = readFooterLength(trailer);
  if (footerLength <= 0 || footerLength + 8 > length) {
    throw ParquetFormatException('invalid footer length $footerLength');
  }
  if (tail != null && footerLength + 8 <= tail.length) {
    return parseFooter(tail.slice(tail.length - 8 - footerLength));
  }
  final footerBytes = await source.read(
    length - 8 - footerLength,
    footerLength + 8,
  );
  return parseFooter(footerBytes);
}
