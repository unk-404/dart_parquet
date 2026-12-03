import 'dart:async';
import 'dart:typed_data';

import 'package:parquet/parquet.dart';
import 'package:test/test.dart';

void main() {
  test('portable record mapping preserves uint32, uint64 and distinct literal paths', () async {
    final small = field('u32');
    final big = field('value.with.dot');
    final max = (BigInt.one << 64) - BigInt.one;
    final schema =
        (ParquetSchemaBuilder()
              ..addInt32('u32', unsigned: true)
              ..addInt64('value.with.dot', unsigned: true))
            .build();
    final adapter = RowAdapter<BigInt>.define(
      schema: schema,
      read: (row) => row.int64(big),
      write: (value, row) {
        row.setInt32(small, 4294967295);
        row.setInt64(big, value);
      },
    );
    final data = BytesBuilder();
    final sink = StreamController<List<int>>();
    final drained = sink.stream.forEach(data.add);
    final writer = await Parquet.writer(
      ParquetOutput.toSink(sink.sink),
      schema: schema,
    );
    await writer.writeRows(
      Stream.fromIterable([BigInt.zero, max]),
      adapter,
      batchRows: 1,
    );
    await writer.finish();
    await sink.close();
    await drained;
    final reader = Parquet.openSync(ParquetSyncInput.bytes(data.takeBytes()));
    try {
      expect(reader.scan(where: big.eq(max)).rows(adapter.read), [max]);
      expect(reader.scan().rows((row) => row.int32(small)), [
        4294967295,
        4294967295,
      ]);
      expect(
        () => reader.scan(columns: [field('value').child('with.dot')]),
        throwsA(isA<ParquetFormatException>()),
      );
      final none = reader.scan(columns: [], where: big.eq(max)).collect();
      expect(none.numRows, 1);
      expect(none.columns, isEmpty);
    } finally {
      await reader.close();
    }
  });
}
