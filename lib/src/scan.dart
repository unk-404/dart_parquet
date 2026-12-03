part of 'reader.dart';

/// A schema path. Dots inside a segment are literal characters.
final class FieldPath {
  FieldPath._(Iterable<String> segments)
    : segments = List.unmodifiable(segments);
  final List<String> segments;
  FieldPath child(String name) => FieldPath._([...segments, name]);
  ColumnPredicate eq(Object value) =>
      ColumnPredicate.path(segments, FilterOperator.eq, value);
  ColumnPredicate notEq(Object value) =>
      ColumnPredicate.path(segments, FilterOperator.notEq, value);
  ColumnPredicate ltEq(Object value) =>
      ColumnPredicate.path(segments, FilterOperator.ltEq, value);
  ColumnPredicate gtEq(Object value) =>
      ColumnPredicate.path(segments, FilterOperator.gtEq, value);
  ColumnPredicate isNotNull() =>
      ColumnPredicate.path(segments, FilterOperator.isNotNull);
  ColumnPredicate lt(Object value) =>
      ColumnPredicate.path(segments, FilterOperator.lt, value);
  ColumnPredicate gt(Object value) =>
      ColumnPredicate.path(segments, FilterOperator.gt, value);
  ColumnPredicate isIn(Iterable<Object?> values) => ColumnPredicate.path(
    segments,
    FilterOperator.inSet,
    List.unmodifiable(values),
  );
  ColumnPredicate isNull() =>
      ColumnPredicate.path(segments, FilterOperator.isNull);
}

FieldPath field(String name) => FieldPath._([name]);

extension TypedParquetRow on ParquetRow {
  Object? get(FieldPath field) => valueAt(field.segments);
  String string(FieldPath field) => get(field) as String;
  int int32(FieldPath field) => integerAt(field.segments).toInt();
  BigInt int64(FieldPath field) => integerAt(field.segments);
  BigInt? nullableInt64(FieldPath field) =>
      get(field) == null ? null : int64(field);
  String? nullableString(FieldPath field) => get(field) as String?;
  ({BigInt unscaled, int scale}) decimal(FieldPath field) =>
      decimalAt(field.segments);
  ({BigInt value, TimeUnit unit, bool isAdjustedToUtc}) timestamp(
    FieldPath field,
  ) {
    final type = table.schema.columnByPath(field.segments)?.logicalType;
    if (type is! TimestampLogicalType) {
      throw ArgumentError('Expected TIMESTAMP at field');
    }
    return (
      value: int64(field),
      unit: type.unit,
      isAdjustedToUtc: type.isAdjustedToUtc,
    );
  }
}

class _ScanPlan {
  _ScanPlan(ParquetSchema schema, this.output, this.where) {
    final dependencies = <List<String>>[];
    if (where == null) {
      physical = output;
    } else if (_dependencies(where!, dependencies)) {
      physical = projectLeaves(schema, {
        for (final c in output.sourceColumns) c.leafIndex,
        for (final c in projectPaths(schema, dependencies).sourceColumns)
          c.leafIndex,
      });
    } else {
      physical = projectSchema(schema, null);
    }
  }

  final ProjectedSchema output;
  final ParquetPredicate? where;
  late final ProjectedSchema physical;

  static bool _dependencies(
    ParquetPredicate predicate,
    List<List<String>> result,
  ) {
    if (predicate is ColumnPredicate) {
      result.add(predicate.path);
      return true;
    }
    if (predicate is NotPredicate) {
      return _dependencies(predicate.child, result);
    }
    final children = predicate is AndPredicate
        ? predicate.children
        : predicate is OrPredicate
        ? predicate.children
        : null;
    return children != null && children.every((p) => _dependencies(p, result));
  }

  ParquetTable apply(ParquetTable table) {
    final predicate = where;
    if (predicate != null) table = table.filterRows(predicate);
    if (physical.sourceColumns.length == output.sourceColumns.length) {
      return table;
    }
    return ParquetTable(
      schema: output.schema,
      numRows: table.numRows,
      columns: [
        for (final node in output.schema.root.children)
          _selectNode(node, table[node.name]),
      ],
    );
  }

  static ParquetColumn _selectNode(SchemaNode node, ParquetColumn column) {
    if (column is StructColumn) {
      return StructColumn(
        name: column.name,
        length: column.length,
        validity: column.validity,
        fields: {
          for (final child in node.children)
            child.name: _selectNode(child, column.fields[child.name]!),
        },
      );
    }
    if (column is ListColumn && node.children.isNotEmpty) {
      var element = node.children.first;
      if (element.isRepeated &&
          element.children.length == 1 &&
          element.name == 'list') {
        element = element.children.first;
      }
      return ListColumn(
        name: column.name,
        validity: column.validity,
        offsets: column.offsets,
        child: _selectNode(element, column.child),
      );
    }
    return column;
  }
}

extension ParquetScanning on ParquetReader {
  /// Builds a reusable query. Its limit counts matching rows in file order.
  ParquetScan scan({
    List<FieldPath>? columns,
    ParquetPredicate? where,
    Iterable<int>? groups,
    int? limit,
    int? batchRows,
  }) {
    if (limit != null && limit < 0) throw RangeError.value(limit, 'limit');
    if (batchRows != null && batchRows <= 0) {
      throw RangeError.value(batchRows, 'batchRows');
    }
    final indices = groups == null ? null : (groups.toSet().toList()..sort());
    if (indices != null) {
      for (final i in indices) {
        RangeError.checkValidIndex(i, metadata, 'row group', numRowGroups);
      }
    }
    final output = columns == null
        ? projectSchema(schema, options.columns)
        : projectPaths(schema, columns.map((p) => p.segments));
    return ParquetScan._(
      this,
      _ScanPlan(schema, output, where ?? options.predicate),
      indices,
      limit,
      batchRows,
    );
  }
}

final class ParquetScan {
  ParquetScan._(
    this._reader,
    this._plan,
    this._groups,
    this._limit,
    this._batchRows,
  );
  final ParquetReader _reader;
  final _ScanPlan _plan;
  final List<int>? _groups;
  final int? _limit;
  final int? _batchRows;

  Iterable<int> get _indices sync* {
    final indices = _groups ?? Iterable<int>.generate(_reader.numRowGroups);
    for (final i in indices) {
      final group = _reader.metadata.rowGroup(i);
      if ((_plan.where?.mayMatch(group) ?? true) &&
          (_reader.options.rowGroupFilter?.call(group) ?? true)) {
        yield i;
      }
    }
  }

  Iterable<RecordBatch> _split(ParquetTable table, int? remaining) sync* {
    final count = remaining != null && remaining < table.numRows
        ? remaining
        : table.numRows;
    if (count == 0) return;
    final step = _batchRows ?? count;
    for (var start = 0; start < count; start += step) {
      final end = start + step < count ? start + step : count;
      if (start == 0 && end == table.numRows) {
        yield RecordBatch.fromTable(table);
      } else {
        final rows = List<int>.generate(
          end - start,
          (i) => i + start,
          growable: false,
        );
        yield RecordBatch(
          schema: table.schema,
          numRows: rows.length,
          columns: [for (final c in table.columns) takeColumnRows(c, rows)],
        );
      }
    }
  }

  Stream<RecordBatch> batches() async* {
    var remaining = _limit;
    if (remaining == 0) return;
    for (final i in _indices) {
      final index = _IndexedScan(this, _reader.metadata.rowGroup(i), remaining);
      final indexed = _reader._sync == null
          ? await index.read(_reader._async!)
          : index.readSync(_reader._sync);
      final table =
          indexed ??
          await _reader._readProjected(
            i,
            _plan.physical,
            _plan.where == null ? remaining : null,
          );
      if (table.numRows == 0) continue;
      for (final batch in _split(_plan.apply(table), remaining)) {
        yield batch;
        if (remaining != null) {
          remaining -= batch.numRows;
          if (remaining == 0) return;
        }
      }
    }
  }

  Iterable<RecordBatch> _syncBatches() sync* {
    var remaining = _limit;
    if (remaining == 0) return;
    for (final i in _indices) {
      final index = _IndexedScan(this, _reader.metadata.rowGroup(i), remaining);
      final table =
          index.readSync(_reader._sync!) ??
          _reader._readProjectedSync(
            i,
            _plan.physical,
            _plan.where == null ? remaining : null,
          );
      if (table.numRows == 0) continue;
      for (final batch in _split(_plan.apply(table), remaining)) {
        yield batch;
        if (remaining != null) {
          remaining -= batch.numRows;
          if (remaining == 0) return;
        }
      }
    }
  }

  Future<ParquetTable> collect() async => _collectScan(
    _plan.output.schema,
    await batches().map((b) => b.toTable()).toList(),
  );

  Stream<T> rows<T>(T Function(ParquetRow) read) async* {
    await for (final batch in batches()) {
      for (final row in batch.toTable().rows) {
        yield read(row);
      }
    }
  }
}

/// A synchronous session over a random-access memory or file source.
final class ParquetSyncReader {
  ParquetSyncReader(this.reader) {
    if (!reader.supportsSyncReads) {
      throw ArgumentError('Expected a synchronous source');
    }
  }
  final ParquetReader reader;
  ParquetMetadata get metadata => reader.metadata;
  ParquetSchema get schema => reader.schema;
  ParquetSyncScan scan({
    List<FieldPath>? columns,
    ParquetPredicate? where,
    Iterable<int>? groups,
    int? limit,
    int? batchRows,
  }) => ParquetSyncScan._(
    reader.scan(
      columns: columns,
      where: where,
      groups: groups,
      limit: limit,
      batchRows: batchRows,
    ),
  );
  Future<void> close() => reader.close();
}

final class ParquetSyncScan {
  ParquetSyncScan._(this._scan);
  final ParquetScan _scan;
  Iterable<RecordBatch> batches() => _scan._syncBatches();
  ParquetTable collect() => _collectScan(_scan._plan.output.schema, [
    for (final b in batches()) b.toTable(),
  ]);
  Iterable<T> rows<T>(T Function(ParquetRow) read) sync* {
    for (final batch in batches()) {
      for (final row in batch.toTable().rows) {
        yield read(row);
      }
    }
  }
}

ParquetTable _collectScan(ParquetSchema schema, List<ParquetTable> tables) {
  if (tables.isNotEmpty) return concatTables(schema, tables);
  final leaves = {
    for (final c in schema.columns) c.leafIndex: DecodedColumnChunk.empty(c),
  };
  return ParquetTable(
    schema: schema,
    numRows: 0,
    columns: [
      for (final node in schema.root.children)
        buildNodeColumn(node, schema, leaves, 0),
    ],
  );
}
