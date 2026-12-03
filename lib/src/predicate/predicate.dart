/// Predicate pushdown over Parquet row-group statistics.
///
/// The v0.1.2 predicate API is intentionally conservative: a returned `true`
/// means the row group *may* contain matching rows; `false` means it can be
/// skipped without reading any pages. Missing/unsupported statistics never
/// produce false negatives.
library;

import 'dart:convert';
import 'dart:typed_data';

import '../metadata/metadata.dart';
import '../schema/schema.dart';
import '../table/table.dart';
import '../table/selection.dart';

/// Comparison used by [ColumnPredicate].
enum FilterOperator { eq, notEq, lt, ltEq, gt, gtEq, isNull, isNotNull, inSet }

/// A row-group pruning predicate.
abstract class ParquetPredicate {
  const ParquetPredicate();

  /// Whether [rowGroup] may contain a matching row.
  bool mayMatch(RowGroupMetaData rowGroup);

  /// Row-level evaluation used by [ParquetTable.filterRows].
  bool matchesRow(ParquetRow row);
}

/// Predicate on one dotted column path.
final class ColumnPredicate extends ParquetPredicate {
  ColumnPredicate(String path, this.operator, [this.value])
    : path = List<String>.unmodifiable(path.split('.'));

  ColumnPredicate.path(Iterable<String> segments, this.operator, [this.value])
    : path = List<String>.unmodifiable(segments) {
    if (path.isEmpty) throw ArgumentError('Empty predicate path');
  }

  final List<String> path;
  final FilterOperator operator;
  final Object? value;

  @override
  bool mayMatch(RowGroupMetaData rowGroup) {
    final chunk = rowGroup.columnByPath(path);
    if (chunk == null) return true;
    final stats = chunk.statistics;
    if (stats == null) return true;
    return mayMatchStatistics(chunk, stats, chunk.numValues);
  }

  /// Applies the same conservative comparison to row-group or page bounds.
  bool mayMatchStatistics(
    ColumnChunkMetaData chunk,
    Statistics stats,
    int numValues,
  ) {
    final nullCount = stats.nullCount;
    switch (operator) {
      case FilterOperator.isNull:
        return nullCount == null || nullCount > 0;
      case FilterOperator.isNotNull:
        return nullCount == null || nullCount < numValues;
      default:
        if (nullCount != null && nullCount >= numValues) return false;
    }
    final descriptor = chunk.descriptor;
    if (descriptor == null || descriptor.maxRepLevel > 0) return true;
    if ((descriptor.physicalType == PhysicalType.float ||
            descriptor.physicalType == PhysicalType.double) &&
        operator == FilterOperator.notEq &&
        stats.nanCount != 0) {
      return true;
    }
    final logical = descriptor.logicalType;
    if (logical?.kind == LogicalTypeKind.decimal ||
        logical is IntegerLogicalType && !logical.isSigned) {
      return true;
    }
    if ((descriptor.physicalType == PhysicalType.byteArray ||
            descriptor.physicalType == PhysicalType.fixedLenByteArray) &&
        (stats.minValue == null || stats.maxValue == null)) {
      return true;
    }
    if (descriptor.physicalType == PhysicalType.fixedLenByteArray &&
        (logical?.kind == LogicalTypeKind.float16 ||
            descriptor.node.convertedType == ConvertedType.interval)) {
      return true;
    }
    if (!chunk.hasTypeOrder &&
        (descriptor.physicalType == PhysicalType.byteArray ||
            descriptor.physicalType == PhysicalType.fixedLenByteArray)) {
      return true;
    }
    final min = _decode(
      chunk,
      chunk.hasTypeOrder ? stats.minValue ?? stats.min : stats.min,
    );
    final max = _decode(
      chunk,
      chunk.hasTypeOrder ? stats.maxValue ?? stats.max : stats.max,
    );
    if (min == null ||
        max == null ||
        min is double && min.isNaN ||
        max is double && max.isNaN) {
      return true;
    }
    if (operator == FilterOperator.inSet) return _inRange(min, max);
    final target = value;
    if (target == null) return true;
    final cmpMin = _compareValues(min, target);
    final cmpMax = _compareValues(max, target);
    if (cmpMin == null || cmpMax == null) return true;
    return switch (operator) {
      FilterOperator.eq => cmpMin <= 0 && cmpMax >= 0,
      FilterOperator.notEq => !(cmpMin == 0 && cmpMax == 0),
      FilterOperator.lt => cmpMin < 0,
      FilterOperator.ltEq => cmpMin <= 0,
      FilterOperator.gt => cmpMax > 0,
      FilterOperator.gtEq => cmpMax >= 0,
      FilterOperator.inSet => _inRange(min, max),
      FilterOperator.isNull || FilterOperator.isNotNull => true,
    };
  }

  bool _inRange(Object min, Object max) {
    final values = value;
    if (values is! Iterable) return true;
    for (final item in values) {
      final target = item;
      if (target != null) {
        final cmpMin = _compareValues(min, target);
        final cmpMax = _compareValues(max, target);
        if (cmpMin == null || cmpMax == null || cmpMin <= 0 && cmpMax >= 0) {
          return true;
        }
      }
    }
    return false;
  }

  @override
  bool matchesRow(ParquetRow row) {
    final actual = row.valueAt(path);
    if (actual == null) return _matchValue(null);
    final type = row.table.schema.columnByPath(path)?.logicalType;
    if (type is IntegerLogicalType && !type.isSigned) {
      return _matchValue(row.integerAt(path));
    }
    if (type is DecimalLogicalType &&
        (value is num || value is BigInt || operator == FilterOperator.inSet)) {
      return _matchValue(row.decimalAt(path).unscaled);
    }
    return _matchValue(actual);
  }

  bool _matchValue(Object? actual) {
    switch (operator) {
      case FilterOperator.isNull:
        return actual == null;
      case FilterOperator.isNotNull:
        return actual != null;
      default:
        if (actual == null) return false;
    }
    if (operator == FilterOperator.inSet) {
      final values = value;
      if (values is! Iterable) return false;
      return values.any((item) => _equal(actual, item));
    }
    final target = value;
    if (actual is double && actual.isNaN || target is double && target.isNaN) {
      return operator == FilterOperator.notEq;
    }
    final cmp = _compareValues(actual, target);
    if (cmp == null) return false;
    return switch (operator) {
      FilterOperator.eq => cmp == 0,
      FilterOperator.notEq => cmp != 0,
      FilterOperator.lt => cmp < 0,
      FilterOperator.ltEq => cmp <= 0,
      FilterOperator.gt => cmp > 0,
      FilterOperator.gtEq => cmp >= 0,
      FilterOperator.inSet => false,
      FilterOperator.isNull || FilterOperator.isNotNull => true,
    };
  }
}

/// Logical AND.
final class AndPredicate extends ParquetPredicate {
  const AndPredicate(this.children);
  final List<ParquetPredicate> children;

  @override
  bool mayMatch(RowGroupMetaData rowGroup) =>
      children.every((child) => child.mayMatch(rowGroup));

  @override
  bool matchesRow(ParquetRow row) =>
      children.every((child) => child.matchesRow(row));
}

/// Logical OR.
final class OrPredicate extends ParquetPredicate {
  const OrPredicate(this.children);
  final List<ParquetPredicate> children;

  @override
  bool mayMatch(RowGroupMetaData rowGroup) =>
      children.any((child) => child.mayMatch(rowGroup));

  @override
  bool matchesRow(ParquetRow row) =>
      children.any((child) => child.matchesRow(row));
}

/// Logical NOT. Unsatisfiable when the child is proven impossible.
final class NotPredicate extends ParquetPredicate {
  const NotPredicate(this.child);
  final ParquetPredicate child;

  @override
  bool mayMatch(RowGroupMetaData rowGroup) => true;

  @override
  bool matchesRow(ParquetRow row) => !child.matchesRow(row);
}

Object? _decode(ColumnChunkMetaData chunk, Uint8List? raw) {
  if (raw == null) return null;
  final descriptor = chunk.descriptor;
  if (descriptor == null) return null;
  final data = ByteData.sublistView(raw);
  try {
    switch (descriptor.physicalType) {
      case PhysicalType.boolean:
        return raw.isNotEmpty && raw[0] != 0;
      case PhysicalType.int32:
        return raw.length >= 4 ? data.getInt32(0, Endian.little) : null;
      case PhysicalType.int64:
        if (raw.length < 8) return null;
        final lo = data.getUint32(0, Endian.little);
        final hi = data.getUint32(4, Endian.little);
        return ((BigInt.from(hi) << 32) | BigInt.from(lo)).toSigned(64);
      case PhysicalType.float:
        return raw.length >= 4 ? data.getFloat32(0, Endian.little) : null;
      case PhysicalType.double:
        return raw.length >= 8 ? data.getFloat64(0, Endian.little) : null;
      case PhysicalType.byteArray:
        return raw;
      case PhysicalType.fixedLenByteArray:
        return raw;
      case PhysicalType.int96:
        return null;
    }
  } on RangeError {
    return null;
  }
}

int? _compareValues(Object? a, Object? b) {
  if (a == null || b == null) return null;
  if (a is BigInt && b is BigInt) return a.compareTo(b);
  if (a is BigInt && b is int) return a.compareTo(BigInt.from(b));
  if (a is int && b is BigInt) return BigInt.from(a).compareTo(b);
  if (a is num && b is num) return a == b ? 0 : a.compareTo(b);
  if (a is String && b is String) {
    return a == b ? 0 : _bytesCompare(utf8.encode(a), utf8.encode(b));
  }
  if (a is bool && b is bool) {
    if (a == b) return 0;
    return a ? 1 : -1;
  }
  if (a is Uint8List) {
    final bytes = b is String ? utf8.encode(b) : (b is List<int> ? b : null);
    if (bytes == null) return null;
    return _bytesCompare(a, bytes);
  }
  return null;
}

bool _equal(Object? a, Object? b) {
  if (a is double && a.isNaN || b is double && b.isNaN) return false;
  return _compareValues(a, b) == 0;
}

int _bytesCompare(List<int> a, List<int> b) {
  final n = a.length < b.length ? a.length : b.length;
  for (var i = 0; i < n; i++) {
    final d = a[i] - b[i];
    if (d != 0) return d;
  }
  return a.length.compareTo(b.length);
}

/// Row-level filtering for flat tables.
extension ParquetTablePredicate on ParquetTable {
  /// Returns a table containing only rows matching [predicate].
  ///
  /// Retains the children and validity of each selected nested row.
  ParquetTable filterRows(ParquetPredicate predicate) {
    final rows = <int>[
      for (var i = 0; i < numRows; i++)
        if (predicate.matchesRow(ParquetRow(this, i))) i,
    ];
    if (rows.length == numRows) return this;
    return ParquetTable(
      schema: schema,
      columns: [for (final column in columns) takeColumnRows(column, rows)],
      numRows: rows.length,
    );
  }
}
