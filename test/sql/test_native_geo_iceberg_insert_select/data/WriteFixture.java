// SPDX-License-Identifier: Apache-2.0
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HexFormat;
import org.apache.hadoop.conf.Configuration;
import org.apache.parquet.column.schema.EdgeInterpolationAlgorithm;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;
import org.apache.parquet.schema.Types;

public final class WriteFixture {
    public static void main(String[] args) throws Exception {
        var inputs = Path.of(args[0]);
        var output = Path.of(args[1]);
        var conf = new Configuration();
        conf.set("fs.file.impl", "org.apache.hadoop.fs.RawLocalFileSystem");
        try (var tables = Files.list(inputs)) {
            for (var table : tables.filter(Files::isDirectory).sorted().toList()) {
                String name = table.getFileName().toString();
                var schema = MessageTypeParser.parseMessageType(Files.readString(table.resolve("parquet.txt")));
                if (name.equals("explicit_g")) {
                    var annotation = LogicalTypeAnnotation.geographyType("oGc:CrS84", EdgeInterpolationAlgorithm.SPHERICAL);
                    var g = Types.optional(PrimitiveTypeName.BINARY).as(annotation).id(2).named("g");
                    schema = new MessageType("fixture", schema.getType("id"), g);
                }
                long groupSize = switch (name) {
                    case "rollback" -> 8192;
                    case "mixed" -> 384;
                    default -> 144;
                };
                var groups = new SimpleGroupFactory(schema);
                try (var files = Files.list(table)) {
                    for (var file : files.filter(p -> p.toString().endsWith(".tsv")).sorted().toList()) {
                        var dest = output.resolve(name).resolve(file.getFileName().toString().replace(".tsv", ".parquet"));
                        Files.createDirectories(dest.getParent());
                        var path = new org.apache.hadoop.fs.Path(dest.toUri());
                        try (var writer = ExampleParquetWriter.builder(path).withConf(conf).withType(schema)
                                .withDictionaryEncoding(false).withCompressionCodec(CompressionCodecName.ZSTD)
                                .withRowGroupSize(groupSize).withMinRowCountForPageSizeCheck(1)
                                .withMaxRowCountForPageSizeCheck(2).build()) {
                            for (String line : Files.readAllLines(file)) {
                                var fields = line.split("\t", -1);
                                var row = groups.newGroup().append("id", Long.parseLong(fields[0]));
                                for (int i = 1; i < fields.length; ++i) {
                                    if (!fields[i].isEmpty()) {
                                        row.add(i, Binary.fromConstantByteArray(HexFormat.of().parseHex(fields[i])));
                                    }
                                }
                                writer.write(row);
                            }
                        }
                    }
                }
            }
        }
    }
}
