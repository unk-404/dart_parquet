import 'dart:async';
import 'dart:typed_data';

import 'io/http_range_example.dart';
import 'io/source.dart';
import 'metadata/metadata.dart';
import 'predicate/predicate.dart';
import 'reader.dart';
import 'table/table.dart';
import 'util/bytes.dart';
import 'writer/shredder.dart';
import 'writer/writer.dart';

/// Random-access input for an asynchronous Parquet session.
final class ParquetInput {
  const ParquetInput.openWith(this._open);
  final Future<ParquetSource> Function() _open;

  factory ParquetInput.bytes(Uint8List bytes, {bool copy = false}) {
    final memory = MemorySource.fromUint8List(
      copy ? Uint8List.fromList(bytes) : bytes,
    );
    return ParquetInput.openWith(() async => SyncSourceAdapter(memory));
  }

  /// Transfers the source's close responsibility to the session.
  factory ParquetInput.source(ParquetSource source) =>
      ParquetInput.openWith(() async => source);
  factory ParquetInput.ranges({
    required int length,
    required Future<Uint8List> Function(int offset, int length) read,
  }) {
    if (length < 0) throw RangeError.value(length, 'length');
    return ParquetInput.openWith(
      () async => HttpRangeSource(
        lengthProvider: () async => length,
        fetchRange: (offset, count) async =>
            Bytes.view(await read(offset, count)),
      ),
    );
  }

  /// Collects a single-subscription stream for footer access, with a hard byte limit.
  static Future<ParquetInput> spool(
    Stream<List<int>> stream, {
    required int maxBytes,
  }) async {
    if (maxBytes < 0) throw RangeError.value(maxBytes, 'maxBytes');
    final buffer = BytesBuilder();
    await for (final chunk in stream) {
      if (chunk.length > maxBytes - buffer.length) {
        throw StateError('Parquet input exceeds spool limit');
      }
      buffer.add(chunk);
    }
    return ParquetInput.bytes(buffer.takeBytes());
  }
}

abstract final class ParquetSyncInput {
  static SyncParquetSource bytes(Uint8List bytes, {bool copy = false}) =>
      MemorySource.fromUint8List(copy ? Uint8List.fromList(bytes) : bytes);
}

final class ParquetOutput {
  const ParquetOutput.openWith(this._open);
  final Future<ParquetStreamWriter> Function(
    ParquetSchema,
    ParquetWriterOptions,
  )
  _open;
  factory ParquetOutput.toSink(
    StreamSink<List<int>> sink, {
    bool takeOwnership = false,
    Future<void> Function()? flush,
  }) => ParquetOutput.openWith(
    (schema, options) async => ParquetStreamWriter.toSink(
      schema,
      sink,
      options: options,
      takeOwnership: takeOwnership,
      flush: flush,
    ),
  );
}

/// An asynchronous reader which owns the input until close completes.
final class ParquetReadSession {
  ParquetReadSession._(this._reader);
  final ParquetReader _reader;
  ParquetMetadata get metadata => _reader.metadata;
  ParquetSchema get schema => _reader.schema;
  ParquetScan scan({
    List<FieldPath>? columns,
    ParquetPredicate? where,
    Iterable<int>? groups,
    int? limit,
    int? batchRows,
  }) => _reader.scan(
    columns: columns,
    where: where,
    groups: groups,
    limit: limit,
    batchRows: batchRows,
  );
  Future<void> close() => _reader.close();
}

abstract final class Parquet {
  static ParquetTable decode(
    Uint8List bytes, {
    ParquetReaderOptions options = const ParquetReaderOptions(verifyCrc: true),
  }) => ParquetReader.fromBytes(bytes, options: options).readTableSync();
  static Uint8List encode(
    ParquetTable table, {
    ParquetWriterOptions options = const ParquetWriterOptions(
      storeIncompressiblePages: true,
    ),
  }) => writeParquetTable(table, options: options);

  static ParquetSyncReader openSync(
    SyncParquetSource source, {
    ParquetReaderOptions options = const ParquetReaderOptions(verifyCrc: true),
  }) {
    try {
      return ParquetSyncReader(
        ParquetReader.fromSyncSource(source, options: options),
      );
    } catch (_) {
      source.close();
      rethrow;
    }
  }

  static Future<ParquetReadSession> open(
    ParquetInput input, {
    ParquetReaderOptions options = const ParquetReaderOptions(verifyCrc: true),
  }) async {
    final source = await input._open();
    try {
      return ParquetReadSession._(
        await ParquetReader.open(source, options: options),
      );
    } catch (_) {
      await source.close();
      rethrow;
    }
  }

  static Future<ParquetStreamWriter> writer(
    ParquetOutput output, {
    required ParquetSchema schema,
    ParquetWriterOptions options = const ParquetWriterOptions(
      storeIncompressiblePages: true,
    ),
  }) async {
    options.validate();
    validateSchemaShape(schema);
    return output._open(schema, options);
  }
}
