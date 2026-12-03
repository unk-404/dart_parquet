/// Columnar table and row view exposed by the reader.
library;

import 'dart:typed_data';

import 'column.dart';
import '../schema/schema.dart';

/// One row group (or a concatenation of row groups) of decoded columns.
final class ParquetTable {
  ParquetTable({
    required this.schema,
    required this.columns,
    required this.numRows,
  }) : _byName = {for (final c in columns) c.name: c};

  final ParquetSchema schema;
  final List<ParquetColumn> columns;
  final int numRows;
  final Map<String, ParquetColumn> _byName;

  ParquetColumn? column(String name) => _byName[name];

  ParquetColumn operator [](String name) {
    final c = _byName[name];
    if (c == null) {
      throw ArgumentError.value(name, 'name', 'no such column');
    }
    return c;
  }

  bool hasColumn(String name) => _byName.containsKey(name);

  ParquetRow row(int index) {
    if (index < 0 || index >= numRows) {
      throw RangeError.range(index, 0, numRows - 1, 'index');
    }
    return ParquetRow(this, index);
  }

  Iterable<ParquetRow> get rows sync* {
    for (var i = 0; i < numRows; i++) {
      yield ParquetRow(this, i);
    }
  }

  Map<String, ParquetColumn> get columnMap => Map.unmodifiable(_byName);
}

/// One row of a [ParquetTable].
final class ParquetRow {
  ParquetRow(this.table, this.index);

  final ParquetTable table;
  final int index;

  Object? operator [](String name) => table[name].value(index);

  /// Resolves a scalar field path through struct columns, preserving parent nulls.
  Object? valueAt(List<String> path) {
    if (path.isEmpty) throw ArgumentError('Empty field path');
    var column = table[path.first];
    for (final name in path.skip(1)) {
      if (column is! StructColumn) {
        throw ArgumentError('Expected a struct at $path');
      }
      if (column.isNull(index)) return null;
      column =
          column.fields[name] ?? (throw ArgumentError('Unknown field $name'));
    }
    return column.value(index);
  }

  /// Converts integer annotations to their exact signed or unsigned magnitude.
  BigInt integerAt(List<String> path) {
    final value = valueAt(path);
    final exact = value is BigInt ? value : BigInt.from(value as int);
    final type = table.schema.columnByPath(path)?.logicalType;
    return type is IntegerLogicalType && !type.isSigned
        ? exact.toUnsigned(type.bitWidth)
        : exact;
  }

  /// Reads the original base-ten scale and signed unscaled integer.
  ({BigInt unscaled, int scale}) decimalAt(List<String> path) {
    final type = table.schema.columnByPath(path)?.logicalType;
    if (type is! DecimalLogicalType) {
      throw ArgumentError('Expected DECIMAL at $path');
    }
    final value = valueAt(path);
    if (value is Uint8List) {
      if (value.isEmpty) throw FormatException('Empty DECIMAL at $path');
      var result = value.first >= 128 ? -BigInt.one : BigInt.zero;
      for (final byte in value) {
        result = (result << 8) | BigInt.from(byte);
      }
      return (unscaled: result, scale: type.scale);
    }
    return (
      unscaled: value is BigInt ? value : BigInt.from(value as int),
      scale: type.scale,
    );
  }

  Map<String, Object?> toMap() {
    final out = <String, Object?>{};
    for (final c in table.columns) {
      out[c.name] = c.value(index);
    }
    return out;
  }

  @override
  String toString() => 'ParquetRow($index, ${toMap()})';
}
