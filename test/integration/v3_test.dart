@TestOn('vm')
library;

import 'dart:async';
import 'dart:io';
import 'dart:typed_data';

import 'package:parquet/io.dart';
import 'package:test/test.dart';

void main() {
  final fixture = File('test/fixtures/v3_mixed_pages.parquet');
  final id = field('id');
  final label = field('label');

  test(
    'PyArrow dictionary fallback preserves each row and null in file order',
    () {
      final data = fixture.readAsBytesSync();
      final table = Parquet.decode(data);
      expect(table.numRows, 576);
      for (var i = 0; i < 576; i++) {
        expect(
          table.row(i).get(label),
          i % 19 == 0 ? null : 'item-${i.toString().padLeft(4, '0')}',
        );
      }
      final written = Parquet.encode(
        table,
        options: const ParquetWriterOptions(
          dataPageVersion: 2,
          writePageIndex: true,
          pageSize: 256,
          storeIncompressiblePages: true,
        ),
      );
      final reader = ParquetReader.fromBytes(written);
      final decimal = reader.metadata.rowGroup(0).columnByPath([
        'dec',
      ])!.statistics!;
      expect(decimal.minValue, [255, 255, 254, 212]); // -300, big endian
      expect(decimal.maxValue, [0, 0, 1, 244]); // 500
      final flags = reader.metadata.rowGroup(0).columnByPath([
        'flag',
      ])!.statistics!;
      expect(flags.minValue, [0]);
      expect(flags.maxValue, [0]);
      expect(reader.readTableSync().row(0).decimal(field('dec')), (
        unscaled: BigInt.from(-300),
        scale: 2,
      ));
    },
  );

  test(
    'hidden predicates, matching limit and literal field segments',
    () async {
      final reader = await Parquet.open(fixture.asParquetInput());
      try {
        final q = reader.scan(
          columns: [label],
          where: id.gt(560),
          limit: 4,
          batchRows: 3,
        );
        final batches = await q.batches().toList();
        expect(batches.map((b) => b.numRows), [3, 1]);
        final names = await q.rows((row) => row.nullableString(label)).toList();
        expect(names, ['item-0561', 'item-0562', 'item-0563', 'item-0564']);
        expect((await q.collect()).hasColumn('id'), isFalse);
        final empty = await reader
            .scan(columns: [], where: id.gt(572))
            .collect();
        expect(empty.numRows, 3);
        expect(empty.schema.numColumns, 0);
        final sync = Parquet.openSync(
          ParquetSyncInput.bytes(fixture.readAsBytesSync()),
        );
        try {
          expect(
            sync
                .scan(columns: [label], where: id.gt(560), limit: 4)
                .rows((row) => row.nullableString(label)),
            names,
          );
        } finally {
          await sync.close();
        }
      } finally {
        await Future.wait([reader.close(), reader.close()]);
      }
    },
  );

  test('bounded input and borrowed native handle', () async {
    final bytes = fixture.readAsBytesSync();
    final input = await ParquetInput.spool(
      Stream.fromIterable([bytes.sublist(0, 7), bytes.sublist(7)]),
      maxBytes: bytes.length,
    );
    final r = await Parquet.open(input);
    expect((await r.scan(limit: 1).collect()).numRows, 1);
    await r.close();
    await expectLater(
      ParquetInput.spool(Stream.value(bytes), maxBytes: bytes.length - 1),
      throwsStateError,
    );
    final handle = await fixture.open();
    try {
      final r = await Parquet.open(ParquetIo.inputFromHandle(handle));
      await r.close();
      expect(await handle.length(), bytes.length);
    } finally {
      await handle.close();
    }
  });

  test(
    'streamed records round trip a dotted name and exact signed 64-bit values',
    () async {
      final key = field('id.v1');
      final text = field('label');
      final schema =
          (ParquetSchemaBuilder()
                ..addInt64('id.v1', nullable: false)
                ..addBinary('label', utf8: true))
              .build();
      final adapter = RowAdapter<({BigInt id, String name})>.define(
        schema: schema,
        read: (row) => (id: row.int64(key), name: row.string(text)),
        write: (item, row) {
          row.setInt64(key, item.id);
          row.setString(text, item.name);
        },
      );
      final values = [
        for (var i = 0; i < 6; i++)
          (id: (BigInt.one << 62) + BigInt.from(i), name: 'r$i'),
      ];
      final output = BytesBuilder();
      final stream = StreamController<List<int>>();
      final flushed = stream.stream.forEach(output.add);
      final writer = await Parquet.writer(
        ParquetOutput.toSink(stream.sink),
        schema: schema,
      );
      await writer.writeRows(
        Stream.fromIterable(values),
        adapter,
        batchRows: 2,
      );
      await writer.finish();
      await stream.close();
      await flushed;
      final reader = Parquet.openSync(
        ParquetSyncInput.bytes(output.takeBytes()),
      );
      try {
        expect(reader.metadata.numRowGroups, 3);
        expect(reader.scan().rows(adapter.read), values);
      } finally {
        await reader.close();
      }
    },
  );
}
