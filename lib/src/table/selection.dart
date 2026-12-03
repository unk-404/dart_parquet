import 'dart:typed_data';

import '../util/errors.dart';
import '../util/int64.dart';
import 'column.dart';

ParquetColumn takeColumnRows(ParquetColumn column, List<int> rows) {
  final validity = Validity(rows.length);
  for (var i = 0; i < rows.length; i++) {
    if (column.isNull(rows[i])) validity.setNull(i);
  }
  if (column is Int32Column) {
    return Int32Column(
      name: column.name,
      values: Int32List.fromList([for (final row in rows) column.values[row]]),
      validity: validity,
    );
  }
  if (column is Int64Column) {
    final values = Int64Buffer(rows.length);
    for (var i = 0; i < rows.length; i++) {
      final limbs = column.values.getLimbs(rows[i]);
      values.setLimbs(i, limbs.$1, limbs.$2);
    }
    return Int64Column(name: column.name, values: values, validity: validity);
  }
  if (column is Float32Column) {
    return Float32Column(
      name: column.name,
      values: Float32List.fromList([
        for (final row in rows) column.values[row],
      ]),
      validity: validity,
    );
  }
  if (column is Float64Column) {
    return Float64Column(
      name: column.name,
      values: Float64List.fromList([
        for (final row in rows) column.values[row],
      ]),
      validity: validity,
    );
  }
  if (column is BooleanColumn) {
    final bits = Uint8List((rows.length + 7) >> 3);
    for (var i = 0; i < rows.length; i++) {
      if (column.getBool(rows[i])) bits[i >> 3] |= 1 << (i & 7);
    }
    return BooleanColumn(name: column.name, bits: bits, validity: validity);
  }
  if (column is BinaryColumn) {
    final offsets = Uint32List(rows.length + 1);
    var length = 0;
    for (var i = 0; i < rows.length; i++) {
      final row = rows[i];
      length += column.offsets[row + 1] - column.offsets[row];
      offsets[i + 1] = length;
    }
    final data = Uint8List(length);
    for (var i = 0; i < rows.length; i++) {
      data.setRange(
        offsets[i],
        offsets[i + 1],
        column.data,
        column.offsets[rows[i]],
      );
    }
    return BinaryColumn(
      name: column.name,
      data: data,
      offsets: offsets,
      validity: validity,
      isUtf8: column.isUtf8,
    );
  }
  if (column is FixedLenColumn) {
    final data = <int>[];
    for (final row in rows) {
      for (var j = 0; j < column.width; j++) {
        data.add(column.data[row * column.width + j]);
      }
    }
    return FixedLenColumn(
      name: column.name,
      data: Uint8List.fromList(data),
      width: column.width,
      validity: validity,
    );
  }
  if (column is Int96Column) {
    final data = <int>[];
    for (final row in rows) {
      for (var j = 0; j < 12; j++) {
        data.add(column.data[row * 12 + j]);
      }
    }
    return Int96Column(
      name: column.name,
      data: Uint8List.fromList(data),
      validity: validity,
    );
  }
  if (column is StructColumn) {
    return StructColumn(
      name: column.name,
      length: rows.length,
      validity: validity,
      fields: {
        for (final field in column.fields.entries)
          field.key: takeColumnRows(field.value, rows),
      },
    );
  }
  if (column is VariantColumn) {
    return VariantColumn(
      name: column.name,
      validity: validity,
      values: [for (final row in rows) column.values[row]],
    );
  }
  if (column is ListColumn || column is MapColumn) {
    final oldOffsets = column is ListColumn
        ? column.offsets
        : (column as MapColumn).offsets;
    final offsets = Uint32List(rows.length + 1);
    final elements = <int>[];
    for (var i = 0; i < rows.length; i++) {
      final row = rows[i];
      for (var j = oldOffsets[row]; j < oldOffsets[row + 1]; j++) {
        elements.add(j);
      }
      offsets[i + 1] = elements.length;
    }
    if (column is ListColumn) {
      return ListColumn(
        name: column.name,
        validity: validity,
        offsets: offsets,
        child: takeColumnRows(column.child, elements),
      );
    }
    final map = column as MapColumn;
    return MapColumn(
      name: map.name,
      validity: validity,
      offsets: offsets,
      keys: takeColumnRows(map.keys, elements),
      values: takeColumnRows(map.values, elements),
    );
  }
  if (column is NullColumn) {
    return NullColumn(name: column.name, length: rows.length);
  }
  throw ParquetUnsupportedException(
    'row filtering of ${column.runtimeType} is not supported in v0.1.2',
  );
}
