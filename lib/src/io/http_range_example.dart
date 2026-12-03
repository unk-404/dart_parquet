/// Optional HTTP Range source.
///
/// The package deliberately depends on no HTTP client: this adapter takes a
/// length provider and a range fetcher, so any client can drive it:
///
/// ```dart
/// final source = HttpRangeSource(
///   lengthProvider: () async {
///     final response = await client.head(url);
///     return int.parse(response.headers.value('content-length')!);
///   },
///   fetchRange: (offset, length) async {
///     final response = await client.get(
///       url,
///       headers: {'range': 'bytes=$offset-${offset + length - 1}'},
///     );
///     return Bytes.fromUint8List(response.bodyBytes);
///   },
/// );
/// ```
///
/// For real use prefer a client that enforces TLS, retries and `206 Partial
/// Content` handling. This class only validates that each fetch returned the
/// requested number of bytes.
library;

import 'package:blit/blit.dart' show Bytes;

import '../util/errors.dart';
import 'source.dart';

/// Returns the total size of the remote object (one HTTP `HEAD`, for example).
typedef HttpLengthProvider = Future<int> Function();

/// Returns exactly `length` bytes starting at `offset` (one HTTP Range request).
typedef HttpRangeFetcher = Future<Bytes> Function(int offset, int length);

/// Asynchronous [ParquetSource] over HTTP Range requests.
///
/// [length] is fetched lazily once and cached. Reads are not coalesced or
/// cached; wrap the fetcher if you need that.
final class HttpRangeSource implements ParquetRangeSource {
  HttpRangeSource({required this.lengthProvider, required this.fetchRange});

  /// Provides the remote object's total length; called at most once.
  final HttpLengthProvider lengthProvider;

  /// Fetches `[offset, offset + length)` from the remote object.
  final HttpRangeFetcher fetchRange;

  int? _cachedLength;
  bool _closed = false;

  void _checkOpen() {
    if (_closed) throw StateError('HttpRangeSource is closed');
  }

  @override
  Future<int> get length async {
    _checkOpen();
    final cached = _cachedLength;
    if (cached != null) return cached;
    final value = await lengthProvider();
    if (value < 0) {
      throw ParquetFormatException('HTTP source returned a negative length');
    }
    _cachedLength = value;
    return value;
  }

  @override
  Future<Bytes> read(int offset, int length) async {
    _checkOpen();
    if (offset < 0 || length < 0) {
      throw RangeError.range(offset, 0, null, 'offset');
    }
    final fileLength = await this.length;
    RangeError.checkValidRange(offset, offset + length, fileLength);
    if (length == 0) return Bytes.empty;

    final data = await fetchRange(offset, length);
    if (data.length != length) {
      throw ParquetEofException(
        'HTTP range $offset+$length returned ${data.length} bytes',
      );
    }
    return data;
  }

  /// Coalesces nearby object ranges while bounding extra bytes and concurrent requests.
  @override
  Future<List<Bytes>> readRanges(List<ReadRange> ranges) async {
    _checkOpen();
    final size = await length;
    final result = List<Bytes>.filled(ranges.length, Bytes.empty);
    final indices = <int>[];
    for (var i = 0; i < ranges.length; i++) {
      final r = ranges[i];
      RangeError.checkValidRange(r.offset, r.offset + r.length, size);
      if (r.length != 0) indices.add(i);
    }
    indices.sort((a, b) => ranges[a].offset.compareTo(ranges[b].offset));
    Future<void> fetch(int first, int after, int start, int end) async {
      final data = await read(start, end - start);
      for (var i = first; i < after; i++) {
        final index = indices[i];
        final r = ranges[index];
        result[index] = data.slice(
          r.offset - start,
          r.offset - start + r.length,
        );
      }
    }

    final pending = <Future<void>>[];
    for (var i = 0; i < indices.length;) {
      final first = i++;
      final base = ranges[indices[first]];
      var end = base.offset + base.length;
      var extra = 0;
      while (i < indices.length) {
        final next = ranges[indices[i]];
        final gap = next.offset > end ? next.offset - end : 0;
        final nextEnd = next.offset + next.length;
        if (extra + gap > 16384 || nextEnd - base.offset > (1 << 20)) break;
        extra += gap;
        if (nextEnd > end) end = nextEnd;
        i++;
      }
      pending.add(fetch(first, i, base.offset, end));
      if (pending.length == 4) {
        await Future.wait(pending);
        pending.clear();
      }
    }
    await Future.wait(pending);
    return result;
  }

  @override
  Future<void> close() async {
    _closed = true;
  }
}
