/// The LZO Parquet codec (raw LZO1X blocks and Hadoop framing).
library;

import 'dart:typed_data';

import 'package:blit/blit.dart' show Bytes;
import 'package:lzo_neo/lzo_neo.dart' as lzo;

import '../format/enums.dart';
import '../util/errors.dart';
import 'codec.dart';
import 'codec_util.dart';
import 'hadoop_block_stream.dart';

/// LZO1X codec for Parquet pages (codec 3).
///
/// The Parquet spec describes LZO as a bare LZO1X block, but real parquet-java
/// files use `com.hadoop.compression.lzo.LzoCodec`, i.e. Hadoop's
/// `BlockCompressorStream`: `[u32 BE uncompressed blockLen]
/// [u32 BE compressed chunkLen][chunk]...`, where a block normally carries
/// several 64 KiB chunks.
///
/// [decode] therefore accepts both representations: Hadoop framing first, then
/// a single raw LZO1X block whose output size is the page header's
/// `uncompressed_page_size`. [encode] writes framed data in 128 KiB blocks with
/// one chunk per block, which both Hadoop and this decoder read back.
///
/// LZO is deprecated in Parquet (it requires native code in most readers); this
/// implementation exists so legacy files remain readable.
final class LzoCodec implements CompressionCodec {
  LzoCodec();

  /// A single reusable codec: [lzo.LzoBlockCodec] keeps its compression work memory
  /// between calls. It is not reentrant, but every public method here is
  /// synchronous, so calls cannot interleave.
  static const _config = lzo.LzoBlockCodec.lzo1x();
  final _lzo = _config.openSession();

  /// Block size used by [encode]; matches hadoop-lzo's default 128 KiB block
  /// (its chunks inside a block are 64 KiB, but our decoder accepts any split).
  static const int encodeBlockSize = 128 * 1024;

  @override
  int get codecId => CompressionType.lzo.value;

  @override
  Bytes decode(Bytes input, {required int uncompressedSize}) {
    checkUncompressedSize(uncompressedSize);
    if (uncompressedSize == 0 && input.isEmpty) return Bytes.empty;

    Exception? framedError;
    if (hasHadoopBlockHeader(input, uncompressedSize)) {
      try {
        return decodeHadoopBlockStream(input, uncompressedSize, _decodeChunk);
      } on Exception catch (e) {
        framedError = e;
      }
    }

    try {
      final output = Uint8List(uncompressedSize);
      final written = _lzo.decodeInto(input.asUint8List(), output);
      if (written != uncompressedSize) {
        throw ParquetFormatException(
          'lzo decoded $written bytes, page header declares $uncompressedSize',
        );
      }
      return Bytes.fromUint8List(output);
    } on Exception catch (e, stackTrace) {
      throw ParquetFormatException(
        framedError == null
            ? 'LZO decompression failed: $e'
            : 'LZO decompression failed (Hadoop framing: $framedError; '
                  'raw block: $e)',
        e,
        stackTrace,
      );
    }
  }

  @override
  Bytes encode(Bytes input) => guardEncode('lzo', () {
    if (input.isEmpty) return Bytes.empty;
    final full = input.length ~/ encodeBlockSize;
    final remainder = input.length % encodeBlockSize;
    final size =
        full * (8 + _config.maxEncodedLength(encodeBlockSize)) +
        (remainder == 0 ? 0 : 8 + _config.maxEncodedLength(remainder));
    final out = Uint8List(size);
    final header = ByteData.sublistView(out);
    var position = 0;
    for (var offset = 0; offset < input.length; offset += encodeBlockSize) {
      final count = input.length - offset < encodeBlockSize
          ? input.length - offset
          : encodeBlockSize;
      final block = input.slice(offset, offset + count);
      final written = _lzo.encodeInto(
        block.asUint8List(),
        Uint8List.sublistView(out, position + 8),
      );
      header.setUint32(position, count, Endian.big);
      header.setUint32(position + 4, written, Endian.big);
      position += 8 + written;
    }
    return Bytes.view(out, 0, position);
  });

  int _decodeChunk(Bytes chunk, Uint8List destination) =>
      _lzo.decodeInto(chunk.asUint8List(), destination);
}
