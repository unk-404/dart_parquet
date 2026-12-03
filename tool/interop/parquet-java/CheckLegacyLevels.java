import java.io.ByteArrayInputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;

import org.apache.parquet.bytes.ByteBufferInputStream;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.Encoding;
import org.apache.parquet.column.ValuesType;
import org.apache.parquet.format.CompressionCodec;
import org.apache.parquet.format.Util;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;
import org.apache.parquet.schema.Types;

/** Checks the same V1 fixture used by the Dart reader with Apache's level and value readers. */
class CheckLegacyLevels {
    public static void main(String[] args) throws Exception {
        var file = Files.readAllBytes(Path.of(args[0]));
        int trailer = file.length - 8;
        int footerLength = ByteBuffer.wrap(file).order(ByteOrder.LITTLE_ENDIAN).getInt(trailer);
        var footer = Util.readFileMetaData(new ByteArrayInputStream(file, trailer - footerLength, footerLength));
        var chunk = footer.getRow_groups().get(0).getColumns().get(0).getMeta_data();
        var stream = new ByteArrayInputStream(file, Math.toIntExact(chunk.getData_page_offset()),
                Math.toIntExact(chunk.getTotal_compressed_size()));
        var header = Util.readPageHeader(stream);
        var page = header.getData_page_header();
        if (page.getDefinition_level_encoding() != org.apache.parquet.format.Encoding.BIT_PACKED
                || chunk.getCodec() != CompressionCodec.UNCOMPRESSED || footer.getNum_rows() != 5) {
            throw new AssertionError("Expected an uncompressed five-row V1 BIT_PACKED fixture");
        }

        var input = ByteBufferInputStream.wrap(ByteBuffer.wrap(stream.readNBytes(header.getCompressed_page_size())));
        var path = chunk.getPath_in_schema().toArray(new String[0]);
        var type = Types.optional(PrimitiveTypeName.valueOf(chunk.getType().name())).named(path[0]);
        var column = new ColumnDescriptor(path, type, 0, 1);
        var levels = Encoding.valueOf(page.getDefinition_level_encoding().name())
                .getValuesReader(column, ValuesType.DEFINITION_LEVEL);
        int count = page.getNum_values();
        levels.initFromPage(count, input);
        var values = Encoding.valueOf(page.getEncoding().name()).getValuesReader(column, ValuesType.VALUES);
        values.initFromPage(count, input);

        var rows = new ArrayList<Integer>();
        for (int row = 0; row < count; row++) {
            rows.add(levels.readInteger() == 1 ? Integer.valueOf(values.readInteger()) : null);
        }
        if (!rows.equals(Arrays.asList(10, null, -5, null, 7))) {
            throw new AssertionError("Legacy levels or values differ: " + rows);
        }
        System.out.println("Apache parquet-java verified " + rows);
    }
}
