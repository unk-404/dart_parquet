/// Browser Blob, OPFS and IndexedDB adapters for Parquet sessions.
library;

import 'dart:js_interop';

import 'package:blit/web.dart' as blit;

import 'src/facade.dart';
import 'src/io/blit_source.dart';
import 'src/writer/stream_writer.dart';

export 'parquet.dart';

abstract final class ParquetWeb {
  static ParquetInput blob(JSObject blob, {int cacheLimit = 8 << 20}) =>
      ParquetInput.openWith(
        () async =>
            BlitSource(await blit.openBlob(blob, cacheLimit: cacheLimit)),
      );

  static ParquetInput opfs(String path) => ParquetInput.openWith(
    () async => BlitSource(await blit.BlitFile.open(path)),
  );

  static ParquetInput indexedDb(
    String path, {
    String database = blit.kIdbDatabaseName,
    String store = blit.kIdbStoreName,
  }) => ParquetInput.openWith(
    () async => BlitSource(
      await blit.openIndexedDb(
        path,
        readOnly: true,
        create: false,
        databaseName: database,
        storeName: store,
      ),
    ),
  );

  static ParquetOutput opfsOutput(String path) => _output(
    () => blit.BlitFile.open(path, mode: blit.BlitOpenMode.openOrCreate),
  );

  static ParquetOutput indexedDbOutput(
    String path, {
    String database = blit.kIdbDatabaseName,
    String store = blit.kIdbStoreName,
  }) => _output(
    () => blit.openIndexedDb(path, databaseName: database, storeName: store),
  );

  static ParquetOutput _output(Future<blit.BlitFile> Function() open) =>
      ParquetOutput.openWith((schema, options) async {
        final file = await open();
        try {
          return ParquetStreamWriter(
            schema,
            file,
            options: options,
            takeOwnership: true,
          );
        } catch (_) {
          await file.close();
          rethrow;
        }
      });
}
