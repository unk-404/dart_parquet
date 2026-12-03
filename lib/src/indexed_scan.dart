part of 'reader.dart';

/// A row interval in one flat row group. Every leaf maps it to its own page boundaries.
typedef _Rows = ({int start, int end});
typedef _ChunkWindow = ({List<ReadRange> ranges, List<_Rows> pages});

final class _IndexedScan {
  _IndexedScan(this.query, this.group, this.limit);
  final ParquetScan query;
  final RowGroupMetaData group;
  final int? limit;
  final offsets = <int, OffsetIndex>{};
  ColumnIndex? bounds;
  ParquetBloomFilter? bloom;
  _ScanPlan get plan => query._plan;
  ColumnPredicate? get predicate =>
      plan.where is ColumnPredicate ? plan.where as ColumnPredicate : null;
  ColumnChunkMetaData? get filterColumn =>
      predicate == null ? null : group.columnByPath(predicate!.path);

  bool get eligible {
    if (group.numRows == 0 ||
        plan.physical.sourceColumns.any(
          (c) => c.path.length != 1 || c.maxRepLevel != 0,
        )) {
      return false;
    }
    if (plan.where == null) {
      return limit != null &&
          limit! < group.numRows &&
          (plan.physical.sourceColumns.isEmpty ||
              plan.physical.sourceColumns.any(
                (c) => group.column(c.leafIndex).offsetIndexOffset != null,
              ));
    }
    final filter = filterColumn;
    return filter != null &&
        (filter.columnIndexOffset != null || filter.bloomFilterOffset != null);
  }

  List<({ReadRange range, void Function(Bytes) load})> indexes() {
    final reads = <({ReadRange range, void Function(Bytes) load})>[];
    void add(int? offset, int? length, void Function(Bytes) load) {
      if (offset != null &&
          offset >= 0 &&
          length != null &&
          length > 0 &&
          length <= (1 << 20)) {
        reads.add((range: ReadRange(offset, length), load: load));
      }
    }

    for (final c in plan.physical.sourceColumns) {
      final chunk = group.column(c.leafIndex);
      add(chunk.offsetIndexOffset, chunk.offsetIndexLength, (bytes) {
        final index = parseOffsetIndex(bytes);
        if (_valid(index, chunk)) offsets[c.leafIndex] = index;
      });
    }
    final chunk = filterColumn;
    if (chunk != null) {
      add(
        chunk.columnIndexOffset,
        chunk.columnIndexLength,
        (bytes) => bounds = parseColumnIndex(bytes),
      );
      if (_probes(chunk) != null) {
        add(chunk.bloomFilterOffset, chunk.bloomFilterLength, (bytes) {
          try {
            bloom = ParquetBloomFilter.read(bytes);
          } on ParquetUnsupportedException {
            /* Unknown optional Bloom variant. */
          }
        });
      }
    }
    return reads;
  }

  bool _valid(OffsetIndex index, ColumnChunkMetaData chunk) {
    final pages = index.pageLocations;
    if (pages.isEmpty ||
        pages.first.firstRowIndex != 0 ||
        pages.first.offset != chunk.dataPageOffset) {
      return false;
    }
    final start = chunk.dictionaryPageOffset ?? chunk.dataPageOffset;
    if (start == null || start < 0) return false;
    var physicalEnd = start;
    var previous = -1;
    for (final page in pages) {
      if (page.compressedPageSize <= 0 ||
          page.offset < physicalEnd ||
          page.firstRowIndex <= previous ||
          page.firstRowIndex >= group.numRows) {
        return false;
      }
      physicalEnd = page.offset + page.compressedPageSize;
      previous = page.firstRowIndex;
    }
    return physicalEnd <= start + chunk.totalCompressedSize;
  }

  List<Uint8List>? _probes(ColumnChunkMetaData chunk) {
    final p = predicate!;
    if (p.operator != FilterOperator.eq && p.operator != FilterOperator.inSet) {
      return null;
    }
    final values = p.operator == FilterOperator.eq ? [p.value] : p.value;
    if (values is! Iterable || values.length > 64) return null;
    final result = <Uint8List>[];
    for (final v in values) {
      if (v == null) continue;
      if (chunk.type == PhysicalType.byteArray && v is String) {
        result.add(utf8.encode(v));
      } else if ((chunk.type == PhysicalType.byteArray ||
              chunk.type == PhysicalType.fixedLenByteArray) &&
          v is Uint8List) {
        result.add(v);
      } else if ((chunk.type == PhysicalType.int32 ||
              chunk.type == PhysicalType.int64) &&
          (v is int || v is BigInt)) {
        final width = chunk.type == PhysicalType.int32 ? 4 : 8;
        var n = v is BigInt ? v : BigInt.from(v as int);
        final bytes = Uint8List(width);
        for (var i = 0; i < width; i++) {
          bytes[i] = (n & BigInt.from(255)).toInt();
          n >>= 8;
        }
        result.add(bytes);
      } else {
        return null;
      }
    }
    return result;
  }

  List<_Rows> candidates() {
    final chunk = filterColumn;
    if (chunk == null) return [(start: 0, end: limit!.clamp(0, group.numRows))];
    final probes = bloom == null ? null : _probes(chunk);
    if (probes != null && !probes.any(bloom!.mightContainBytes)) return [];
    final pages = offsets[chunk.descriptor!.leafIndex]?.pageLocations;
    final stats = bounds;
    if (pages == null ||
        stats == null ||
        stats.nullPages.length != pages.length ||
        stats.minValues.length != pages.length ||
        stats.maxValues.length != pages.length ||
        (stats.nullCounts != null &&
            stats.nullCounts!.length != pages.length)) {
      return [(start: 0, end: group.numRows)];
    }
    final matches = <_Rows>[];
    for (var i = 0; i < pages.length; i++) {
      final start = pages[i].firstRowIndex;
      final end = i + 1 < pages.length
          ? pages[i + 1].firstRowIndex
          : group.numRows;
      final nulls = stats.nullPages[i] ? end - start : stats.nullCounts?[i];
      final page = Statistics(
        nullCount: nulls,
        minValue: stats.minValues[i],
        maxValue: stats.maxValues[i],
      );
      if (predicate!.mayMatchStatistics(chunk, page, end - start)) {
        if (matches.isNotEmpty && matches.last.end == start) {
          matches.last = (start: matches.last.start, end: end);
        } else {
          matches.add((start: start, end: end));
        }
      }
    }
    return matches;
  }

  _ChunkWindow window(ColumnDescriptor c, List<_Rows> rows) {
    final chunk = group.column(c.leafIndex);
    final pages = offsets[c.leafIndex]?.pageLocations;
    final data = chunk.dataPageOffset!;
    final dictionary = chunk.dictionaryPageOffset;
    if (pages == null ||
        dictionary == null &&
            chunk.encodings.any(
              (e) =>
                  e == Encoding.plainDictionary || e == Encoding.rleDictionary,
            )) {
      return (
        ranges: [ReadRange(dictionary ?? data, chunk.totalCompressedSize)],
        pages: [(start: 0, end: group.numRows)],
      );
    }
    final ranges = <ReadRange>[];
    final selected = <_Rows>[];
    if (dictionary != null && data > dictionary) {
      ranges.add(ReadRange(dictionary, data - dictionary));
    }
    var candidate = 0;
    for (var i = 0; i < pages.length; i++) {
      final page = pages[i];
      final first = page.firstRowIndex;
      final end = i + 1 < pages.length
          ? pages[i + 1].firstRowIndex
          : group.numRows;
      while (candidate < rows.length && rows[candidate].end <= first) {
        candidate++;
      }
      if (candidate == rows.length) break;
      if (rows[candidate].start >= end) continue;
      if (ranges.isNotEmpty &&
          ranges.last.offset + ranges.last.length == page.offset) {
        final start = ranges.last.offset;
        ranges.last = ReadRange(
          start,
          page.offset + page.compressedPageSize - start,
        );
      } else {
        ranges.add(ReadRange(page.offset, page.compressedPageSize));
      }
      if (selected.isNotEmpty && selected.last.end == first) {
        selected.last = (start: selected.last.start, end: end);
      } else {
        selected.add((start: first, end: end));
      }
    }
    return (ranges: ranges, pages: selected);
  }

  ParquetColumn decode(
    ColumnDescriptor c,
    _ChunkWindow region,
    List<_Rows> rows,
    List<Bytes> data,
  ) {
    final decoder = ColumnChunkReader(
      group.column(c.leafIndex),
      c,
      verifyCrc: query._reader.options.verifyCrc,
    );
    final values = decoder.decodeRanges(data);
    final decodedRows = region.pages.fold(0, (n, r) => n + r.end - r.start);
    if (values.numValues != decodedRows) {
      throw ParquetFormatException(
        'Page index row count disagrees with decoded values',
      );
    }
    final column = buildFlatColumn(c, values);
    final count = rows.fold(0, (n, r) => n + r.end - r.start);
    if (count == decodedRows) return column;
    if (rows.length == 1 && rows.first.start == region.pages.first.start) {
      return sliceColumn(column, count);
    }
    final indices = Uint32List(count);
    var page = 0;
    var base = 0;
    var next = 0;
    for (final match in rows) {
      while (region.pages[page].end <= match.start) {
        final finished = region.pages[page++];
        base += finished.end - finished.start;
      }
      final first = base + match.start - region.pages[page].start;
      for (
        var index = first;
        index < first + match.end - match.start;
        index++
      ) {
        indices[next++] = index;
      }
    }
    return takeColumnRows(column, indices);
  }

  ParquetTable table(List<_Rows> rows, List<ParquetColumn> columns) =>
      ParquetTable(
        schema: plan.physical.schema,
        columns: columns,
        numRows: rows.fold(0, (n, r) => n + r.end - r.start),
      );
  bool _all(List<_Rows> rows) =>
      rows.length == 1 &&
      rows.first.start == 0 &&
      rows.first.end == group.numRows;

  /// A zero-row group need not decode columns. The scanner omits empty batches.
  ParquetTable? readSync(SyncParquetSource source) {
    if (!eligible) return null;
    for (final req in indexes()) {
      req.load(source.read(req.range.offset, req.range.length));
    }
    final rows = candidates();
    if (_all(rows)) return null;
    if (rows.isEmpty) return table(rows, []);
    final columns = <ParquetColumn>[];
    for (final c in plan.physical.sourceColumns) {
      final region = window(c, rows);
      columns.add(
        decode(c, region, rows, [
          for (final r in region.ranges) source.read(r.offset, r.length),
        ]),
      );
    }
    return table(rows, columns);
  }

  Future<ParquetTable?> read(ParquetSource source) async {
    if (!eligible) return null;
    final reqs = indexes();
    final metadata = await _fetch(source, [for (final req in reqs) req.range]);
    for (var i = 0; i < reqs.length; i++) {
      reqs[i].load(metadata[i]);
    }
    final rows = candidates();
    if (_all(rows)) return null;
    if (rows.isEmpty) return table(rows, []);
    final columns = <ParquetColumn>[];
    // Decode each column before requesting the next to bound live page buffers.
    for (final c in plan.physical.sourceColumns) {
      final region = window(c, rows);
      columns.add(decode(c, region, rows, await _fetch(source, region.ranges)));
    }
    return table(rows, columns);
  }

  static Future<List<Bytes>> _fetch(
    ParquetSource source,
    List<ReadRange> ranges,
  ) async {
    final result = <Bytes>[];
    for (var start = 0; start < ranges.length;) {
      var end = start;
      var bytes = 0;
      while (end < ranges.length && end - start < 32) {
        if (end > start && bytes + ranges[end].length > (8 << 20)) break;
        bytes += ranges[end++].length;
      }
      final batch = ranges.sublist(start, end);
      if (source is ParquetRangeSource) {
        final parts = await source.readRanges(batch);
        if (parts.length != batch.length) {
          throw ParquetEofException('Incomplete indexed read');
        }
        for (var i = 0; i < parts.length; i++) {
          if (parts[i].length != batch[i].length) {
            throw ParquetEofException('Short indexed read');
          }
        }
        result.addAll(parts);
      } else {
        for (final r in batch) {
          result.add(await source.read(r.offset, r.length));
        }
      }
      start = end;
    }
    return result;
  }
}
