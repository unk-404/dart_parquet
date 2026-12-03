import 'dart:convert';
import 'dart:typed_data';

import 'reader.dart';
import 'schema/schema.dart';
import 'table/column.dart';
import 'table/table.dart';
import 'util/int64.dart';
import 'writer/stream_writer.dart';

/// Typed application mapping for independent Dart records or domain objects.
final class RowAdapter<T> {
  const RowAdapter.define({
    required this.schema,
    required this.read,
    required this.write,
  });
  final ParquetSchema schema;
  final T Function(ParquetRow row) read;
  final void Function(T value, RowBuilder row) write;
}

/// Writes one application object into the current batch of flat physical columns.
final class RowBuilder {
  RowBuilder._(this._indices, this._columns);
  final Map<String, int> _indices;
  final List<List<Object?>> _columns;
  int _index = 0;
  bool _active = false;

  void set(FieldPath field, Object? value) {
    if (!_active) {
      throw StateError('RowBuilder is valid only within the adapter callback');
    }
    if (field.segments.length != 1) {
      throw ArgumentError('RowBuilder expects a top-level field');
    }
    final index =
        _indices[field.segments.single] ??
        (throw ArgumentError('Unknown field: ${field.segments}'));
    _columns[index][_index] = value is Uint8List
        ? Uint8List.fromList(value)
        : value;
  }

  void setString(FieldPath field, String? value) => set(field, value);
  void setInt32(FieldPath field, int? value) => set(field, value);
  void setInt64(FieldPath field, BigInt? value) => set(field, value);
}

extension ParquetModelWriting on ParquetStreamWriter {
  /// Writes one row group at a time and awaits the sink before consuming more input.
  Future<void> writeRows<T>(
    Stream<T> rows,
    RowAdapter<T> adapter, {
    int batchRows = 1024,
    int batchBytes = 4 << 20,
  }) async {
    if (batchRows <= 0 || batchBytes <= 0) {
      throw ArgumentError('Batch limits must be positive');
    }
    if (!identical(schema, adapter.schema)) {
      final a = schema.columns;
      final b = adapter.schema.columns;
      if (a.length != b.length ||
          Iterable<int>.generate(a.length).any(
            (i) =>
                a[i].name != b[i].name ||
                a[i].physicalType != b[i].physicalType ||
                a[i].logicalType != b[i].logicalType ||
                a[i].typeLength != b[i].typeLength ||
                a[i].repetition != b[i].repetition ||
                a[i].node.fieldId != b[i].node.fieldId,
          )) {
        throw ArgumentError('RowAdapter schema differs from writer schema');
      }
    }
    final fields = schema.root.children;
    if (fields.any((field) => !field.isLeaf || field.isRepeated)) {
      throw UnsupportedError('Use writeBatch for nested row groups');
    }
    final columns = [for (final _ in fields) <Object?>[]];
    final builder = RowBuilder._({
      for (var i = 0; i < fields.length; i++) fields[i].name: i,
    }, columns);
    var count = 0;
    var bytes = 0;
    var firstRow = 0;
    Future<void> flush() async {
      if (count == 0) return;
      final table = ParquetTable(
        schema: schema,
        numRows: count,
        columns: [
          for (var i = 0; i < fields.length; i++)
            _buildColumn(fields[i], columns[i], firstRow),
        ],
      );
      await add(table);
      for (final column in columns) {
        column.clear();
      }
      firstRow += count;
      count = 0;
      bytes = 0;
    }

    await for (final row in rows) {
      for (final column in columns) {
        column.add(null);
      }
      builder._index = count;
      builder._active = true;
      try {
        adapter.write(row, builder);
      } finally {
        builder._active = false;
      }
      for (final column in columns) {
        final value = column[count];
        bytes += value is String
            ? value.length * 3
            : value is Uint8List
            ? value.length
            : 8;
      }
      count++;
      if (count >= batchRows || bytes >= batchBytes) await flush();
    }
    await flush();
  }
}

ParquetColumn _buildColumn(
  SchemaNode node,
  List<Object?> values,
  int firstRow,
) {
  final name = node.name;
  final validity = Validity(values.length);
  for (var i = 0; i < values.length; i++) {
    if (values[i] == null) {
      if (node.isRequired) {
        throw ArgumentError(
          'Missing required field $name at row ${firstRow + i}',
        );
      }
      validity.setNull(i);
    }
  }
  T check<T>(Object? value, int row) {
    if (value is! T) {
      throw ArgumentError('Expected $T for $name at row ${firstRow + row}');
    }
    return value;
  }

  final logical = node.logicalType;
  final unsigned = logical is IntegerLogicalType && !logical.isSigned;
  switch (node.physicalType!) {
    case PhysicalType.int32:
      final result = Int32List(values.length);
      final width = logical is IntegerLogicalType ? logical.bitWidth : 32;
      final range = (BigInt.one << (unsigned ? width : width - 1)).toInt();
      final min = unsigned ? 0 : -range;
      final max = range - 1;
      for (var i = 0; i < values.length; i++) {
        if (values[i] == null) continue;
        final value = check<int>(values[i], i);
        if (value < min || value > max) {
          throw RangeError('INT32 $name at row ${firstRow + i}: $value');
        }
        result[i] = value;
      }
      return Int32Column(name: name, values: result, validity: validity);
    case PhysicalType.int64:
      final result = Int64Buffer(values.length);
      for (var i = 0; i < values.length; i++) {
        final v = values[i];
        if (v == null) continue;
        final n = v is int ? BigInt.from(v) : check<BigInt>(v, i);
        if ((unsigned ? n.toUnsigned(64) : n.toSigned(64)) != n) {
          throw RangeError('INT64 $name at row ${firstRow + i}: $n');
        }
        result.setBigInt(i, n.toSigned(64));
      }
      return Int64Column(name: name, values: result, validity: validity);
    case PhysicalType.boolean:
      final bits = Uint8List((values.length + 7) ~/ 8);
      for (var i = 0; i < values.length; i++) {
        if (values[i] != null && check<bool>(values[i], i)) {
          bits[i >> 3] |= 1 << (i & 7);
        }
      }
      return BooleanColumn(name: name, bits: bits, validity: validity);
    case PhysicalType.float:
      final result = Float32List(values.length);
      for (var i = 0; i < values.length; i++) {
        if (values[i] != null) result[i] = check<num>(values[i], i).toDouble();
      }
      return Float32Column(name: name, values: result, validity: validity);
    case PhysicalType.double:
      final result = Float64List(values.length);
      for (var i = 0; i < values.length; i++) {
        if (values[i] != null) result[i] = check<num>(values[i], i).toDouble();
      }
      return Float64Column(name: name, values: result, validity: validity);
    case PhysicalType.byteArray:
      final utf = logical?.kind == LogicalTypeKind.string;
      final data = BytesBuilder(copy: false);
      final offsets = Uint32List(values.length + 1);
      for (var i = 0; i < values.length; i++) {
        if (values[i] != null) {
          data.add(
            utf
                ? utf8.encode(check<String>(values[i], i))
                : check<Uint8List>(values[i], i),
          );
        }
        offsets[i + 1] = data.length;
      }
      return BinaryColumn(
        name: name,
        data: data.takeBytes(),
        offsets: offsets,
        validity: validity,
        isUtf8: utf,
      );
    case PhysicalType.fixedLenByteArray:
    case PhysicalType.int96:
      final width = node.physicalType == PhysicalType.int96
          ? 12
          : node.typeLength!;
      final data = Uint8List(width * values.length);
      for (var i = 0; i < values.length; i++) {
        if (values[i] == null) continue;
        final value = check<Uint8List>(values[i], i);
        if (value.length != width) {
          throw ArgumentError('Invalid width for $name at row ${firstRow + i}');
        }
        data.setRange(i * width, (i + 1) * width, value);
      }
      if (node.physicalType == PhysicalType.int96) {
        return Int96Column(name: name, data: data, validity: validity);
      }
      return FixedLenColumn(
        name: name,
        data: data,
        width: width,
        validity: validity,
      );
  }
}
