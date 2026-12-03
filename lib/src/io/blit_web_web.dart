/// Browser implementation of the blit Web Blob and IndexedDB adapters.
library;

import 'dart:js_interop';

import 'package:blit/blit.dart' show BlitFile;
import 'package:blit/web.dart' as bw;

Future<BlitFile> openBlobBytesFileWeb(
  Object blob, {
  int cacheLimit = 8 << 20,
}) => bw.openBlob(blob as JSObject, cacheLimit: cacheLimit);

Future<BlitFile> openIdbBytesFileWeb(
  String path, {
  bool create = false,
  bool readOnly = true,
  int chunkSize = 64 * 1024,
  String? databaseName,
  String? storeName,
}) => bw.openIndexedDb(
  path,
  create: create,
  readOnly: readOnly,
  chunkSize: chunkSize,
  databaseName: databaseName ?? bw.kIdbDatabaseName,
  storeName: storeName ?? bw.kIdbStoreName,
);
