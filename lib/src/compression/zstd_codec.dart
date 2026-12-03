/// The ZSTD Parquet codec (Zstandard frames).
library;

import 'package:blit/blit.dart' show Bytes;
import 'package:zstd_neo/zstd_neo.dart' as zstd;

import '../format/enums.dart';
import 'codec.dart';
import 'codec_util.dart';

/// Zstandard codec for Parquet pages (codec 6).
///
/// A Parquet page body is a single zstd frame. Decompression is bounded by the
/// page's `uncompressed_page_size` through [zstd.ZstdCodec.maxOutputSize]; the
/// decoder also rejects frames whose declared window is implausibly large.
final class ZstdCodec implements CompressionCodec {
  const ZstdCodec({this.level = 3});
  static final _decoder = const zstd.ZstdCodec().openSession();
  static final _encoders = <int, zstd.ByteCodecSession>{};

  /// Compression level ([encode] only), 1..19.
  final int level;

  @override
  int get codecId => CompressionType.zstd.value;

  @override
  Bytes decode(Bytes input, {required int uncompressedSize}) {
    checkUncompressedSize(uncompressedSize);
    return guardDecode('zstd', () {
      final out = _decoder.decode(
        input.asUint8List(),
        expectedLength: uncompressedSize,
      );
      return ownBytes(out);
    });
  }

  @override
  Bytes encode(Bytes input) => guardEncode('zstd', () {
    RangeError.checkValueInInterval(level, 1, 19, 'level');
    final encoder = _encoders.putIfAbsent(
      level,
      () => zstd.ZstdCodec(level: level).openSession(),
    );
    final out = encoder.encode(input.asUint8List());
    return ownBytes(out);
  });
}
