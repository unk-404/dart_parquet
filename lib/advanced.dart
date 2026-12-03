/// Physical row groups, low-level I/O, checkpoints, indexes and feature inspection.
library;

export 'parquet.dart';
export 'src/format/enums.dart'
    show
        BoundaryOrder,
        CompressionType,
        ConvertedType,
        Encoding,
        FieldRepetitionType,
        PageType,
        PhysicalType;
export 'src/cdc/cdc.dart';
export 'src/feature.dart';
export 'src/format/logical_type.dart';
export 'src/io/io.dart';
export 'src/io/source.dart';
export 'src/metadata/file_metadata_codec.dart';
export 'src/metadata/metadata.dart';
export 'src/predicate/predicate.dart';
export 'src/reader.dart';
export 'src/schema/schema.dart';
export 'src/table/column.dart';
export 'src/table/record_batch.dart';
export 'src/table/table.dart';
export 'src/variant/variant.dart';
export 'src/writer/writer.dart';
export 'src/util/bytes.dart' show Bytes, Uint64;
export 'src/util/errors.dart';
