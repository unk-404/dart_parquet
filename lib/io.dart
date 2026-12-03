/// Parquet operations on Dart VM files, handles and sinks.
library;

import 'dart:io';

import 'src/facade.dart';
import 'src/io/native_file.dart';
import 'src/io/blit_source.dart';
import 'src/writer/stream_writer.dart';

export 'parquet.dart';

extension ParquetDartFile on File {
  ParquetInput asParquetInput() =>
      ParquetInput.openWith(() => BlitSource.open(path));

  ParquetOutput asParquetOutput() =>
      ParquetOutput.openWith((schema, options) async {
        final sink = openWrite();
        return ParquetStreamWriter.toSink(
          schema,
          sink,
          options: options,
          takeOwnership: true,
          flush: sink.flush,
        );
      });
}

abstract final class ParquetIo {
  /// The reader serializes cursor operations. The caller can reuse the handle after closing the reader.
  static ParquetInput inputFromHandle(
    RandomAccessFile handle, {
    bool takeOwnership = false,
  }) => ParquetInput.source(
    NativeFileSource.fromHandle(handle, takeOwnership: takeOwnership),
  );
}
