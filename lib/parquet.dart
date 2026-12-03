/// Columnar Parquet queries, Dart model mapping and streaming writes.
library;

export 'src/facade.dart';
export 'src/row_adapter.dart';
export 'src/reader.dart'
    show
        ParquetReaderOptions,
        ParquetScan,
        ParquetSyncScan,
        ParquetSyncReader,
        FieldPath,
        field,
        TypedParquetRow;
export 'src/io/source.dart'
    show ParquetSource, SyncParquetSource, ParquetRangeSource, ReadRange;
export 'src/format/enums.dart'
    show CompressionType, PhysicalType, FieldRepetitionType;
export 'src/format/logical_type.dart';
export 'src/metadata/metadata.dart'
    show ParquetMetadata, RowGroupMetaData, ColumnChunkMetaData;
export 'src/predicate/predicate.dart';
export 'src/schema/schema.dart';
export 'src/table/column.dart';
export 'src/table/record_batch.dart' show RecordBatch;
export 'src/table/table.dart';
export 'src/writer/schema_builder.dart';
export 'src/writer/stream_writer.dart' show ParquetStreamWriter;
export 'src/writer/writer_options.dart';
export 'src/util/bytes.dart' show Bytes;
export 'src/util/errors.dart';
