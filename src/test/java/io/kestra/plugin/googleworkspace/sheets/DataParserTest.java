package io.kestra.plugin.googleworkspace.sheets;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.function.IntFunction;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import org.apache.avro.Schema;
import org.apache.avro.SchemaBuilder;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.ql.exec.vector.BytesColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.LongColumnVector;
import org.apache.orc.CompressionKind;
import org.apache.orc.OrcFile;
import org.apache.orc.TypeDescription;
import org.apache.parquet.avro.AvroParquetWriter;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.io.LocalOutputFile;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestFactory;
import org.junit.jupiter.api.io.TempDir;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.*;

/**
 * Also run by the {@code shadowJarTest} Gradle task, to catch classes wrongly excluded from the shadow JAR.
 * No Kestra context nor credentials needed: only CSV parsing uses the {@code RunContext}.
 */
class DataParserTest {
    private static final int ROWS = 100;
    private static final List<Object> HEADERS = List.of("name", "id");

    private final DataParser parser = new DataParser(null);

    @TempDir
    Path tempDir;

    @Test
    void parseExamples() throws IOException {
        for (var includeHeaders : new boolean[] { true, false }) {
            try (var input = example("addresses.avro")) {
                assertExample(parser.parseAvro(input, includeHeaders, null), includeHeaders);
            }
            try (var input = example("addresses.orc")) {
                assertExample(parser.parseORC(input, includeHeaders), includeHeaders);
            }
            try (var input = example("addresses.parquet")) {
                assertExample(parser.parseParquet(input, includeHeaders), includeHeaders);
            }
        }
    }

    // Brotli is left out: neither Parquet nor ORC can write it with the declared dependencies.
    @TestFactory
    Stream<DynamicTest> parseParquetCodecs() {
        return Stream.of("UNCOMPRESSED", "SNAPPY", "GZIP", "ZSTD", "LZ4", "LZ4_RAW")
            .map(codec -> DynamicTest.dynamicTest(codec, () -> assertParquetRoundTrip(codec)));
    }

    private void assertParquetRoundTrip(String codec) throws IOException {
        Schema schema = SchemaBuilder.record("row").fields()
            .requiredString("name")
            .requiredLong("id")
            .endRecord();

        var file = tempDir.resolve(codec + ".parquet");
        try (
            var writer = AvroParquetWriter.<GenericRecord> builder(new LocalOutputFile(file))
                .withSchema(schema)
                .withConf(new Configuration())
                .withCompressionCodec(CompressionCodecName.valueOf(codec))
                .build()
        ) {
            for (int i = 0; i < ROWS; i++) {
                var record = new GenericData.Record(schema);
                record.put("name", "name-" + i);
                record.put("id", (long) i);
                writer.write(record);
            }
        }

        var expected = expectedRows(i -> List.of("name-" + i, String.valueOf(i)));
        try (var input = Files.newInputStream(file)) {
            assertThat(parser.parseParquet(input, true), is(expected));
        }
    }

    @TestFactory
    Stream<DynamicTest> parseOrcCodecs() {
        return Stream.of("NONE", "ZLIB", "SNAPPY", "LZO", "LZ4", "ZSTD")
            .map(codec -> DynamicTest.dynamicTest(codec, () -> assertOrcRoundTrip(codec)));
    }

    private void assertOrcRoundTrip(String codec) throws IOException {
        var schema = TypeDescription.fromString("struct<name:string,id:bigint>");

        var file = tempDir.resolve(codec + ".orc");
        try (
            var writer = OrcFile.createWriter(
                new org.apache.hadoop.fs.Path(file.toUri()),
                OrcFile.writerOptions(new Configuration()).setSchema(schema).compress(CompressionKind.valueOf(codec))
            )
        ) {
            var batch = schema.createRowBatch();
            var names = (BytesColumnVector) batch.cols[0];
            var ids = (LongColumnVector) batch.cols[1];
            for (int i = 0; i < ROWS; i++) {
                int row = batch.size++;
                names.setVal(row, ("name-" + i).getBytes(StandardCharsets.UTF_8));
                ids.vector[row] = i;
            }
            writer.addRowBatch(batch);
        }

        var expected = expectedRows(i -> List.of("name-" + i, (long) i));
        try (var input = Files.newInputStream(file)) {
            assertThat(parser.parseORC(input, true), is(expected));
        }
    }

    private static List<List<Object>> expectedRows(IntFunction<List<Object>> row) {
        var expected = new ArrayList<List<Object>>();
        expected.add(HEADERS);
        IntStream.range(0, ROWS).forEach(i -> expected.add(row.apply(i)));
        return expected;
    }

    private static void assertExample(List<List<Object>> rows, boolean includeHeaders) {
        assertThat(rows, hasSize(includeHeaders ? 7 : 6));
        assertThat(rows, everyItem(hasSize(6)));
        assertThat(rows.getFirst().getFirst(), is(includeHeaders ? "first_name" : "John"));
        assertThat(rows.get(includeHeaders ? 1 : 0).get(1), is("Doe"));
    }

    private static InputStream example(String name) {
        return Objects.requireNonNull(DataParserTest.class.getResourceAsStream("/examples/" + name));
    }
}
