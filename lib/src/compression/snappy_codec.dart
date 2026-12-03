/// The SNAPPY Parquet codec (raw Snappy block format).
library;

import 'package:blit/blit.dart' show Bytes;
import 'package:snappy_neo/snappy_neo.dart' as snappy;

import '../format/enums.dart';
import 'codec.dart';
import 'codec_util.dart';

/// Snappy block codec for Parquet pages (codec 1).
///
/// Parquet stores the raw Snappy block format, not the chunked framing format:
/// a varint uncompressed length followed by literals and back-references. The
/// declared length is checked before decompressing so a corrupt header cannot
/// make Snappy allocate beyond the page's `uncompressed_page_size`.
final class SnappyCodec implements CompressionCodec {
  const SnappyCodec();

  @override
  int get codecId => CompressionType.snappy.value;

  @override
  Bytes decode(Bytes input, {required int uncompressedSize}) {
    checkUncompressedSize(uncompressedSize);
    return guardDecode('snappy', () {
      final out = const snappy.SnappyBlockCodec().decode(
        input.asUint8List(),
        expectedLength: uncompressedSize,
      );
      return ownBytes(out);
    });
  }

  @override
  Bytes encode(Bytes input) => guardEncode(
    'snappy',
    () => ownBytes(const snappy.SnappyBlockCodec().encode(input.asUint8List())),
  );
}
