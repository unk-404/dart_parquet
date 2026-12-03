import 'dart:io';

import 'package:parquet/io.dart';

/// Reads a Parquet file and prints its schema, metadata and first row.
///
/// Usage: `dart run example/parquet_example.dart path/to/file.parquet`
Future<void> main(List<String> args) async {
  final path = args.isEmpty ? 'test/fixtures/plain_snappy.parquet' : args.first;
  final reader = await Parquet.open(File(path).asParquetInput());
  try {
    stdout.writeln('file: $path');
    stdout.writeln(
      'rows: ${reader.metadata.numRows}, row groups: ${reader.metadata.numRowGroups}',
    );
    stdout.writeln('created by: ${reader.metadata.createdBy ?? '(unknown)'}');
    stdout.writeln('schema:');
    for (final column in reader.schema.columns) {
      stdout.writeln(
        '  ${column.dotPath}: ${column.physicalType.name}'
        ' logical=${column.logicalType?.kind.name ?? '-'}'
        ' def=${column.maxDefLevel} rep=${column.maxRepLevel}',
      );
    }
    final table = await reader.scan(limit: 1).collect();
    if (table.numRows > 0) {
      stdout.writeln('first row: ${table.row(0).toMap()}');
    }
  } finally {
    await reader.close();
  }
}
