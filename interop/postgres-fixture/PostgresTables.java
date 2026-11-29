import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.UUID;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.jdbc.JdbcCatalog;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;

public class PostgresTables {

  private static final Namespace NAMESPACE = Namespace.of("shared", "events");
  private static final Schema SCHEMA = new Schema(
    Types.NestedField.required(1, "id", Types.LongType.get())
  );

  public static void main(String[] args) throws Exception {
    var properties = new HashMap<String, String>();
    properties.put("uri", System.getenv("ICEBERG_TEST_JDBC_URI"));
    properties.put("warehouse", args[0]);
    properties.put("jdbc.schema-version", "V1");
    String user = System.getenv("ICEBERG_TEST_JDBC_USER");
    String password = System.getenv("ICEBERG_TEST_JDBC_PASSWORD");
    if (user != null) properties.put("jdbc.user", user);
    if (password != null) properties.put("jdbc.password", password);
    try (var catalog = new JdbcCatalog()) {
      catalog.setConf(new Configuration());
      catalog.initialize(args[1], properties);
      if (
        !"TypeScript".equals(
          catalog.loadNamespaceMetadata(NAMESPACE).get("owner")
        )
      ) {
        throw new IllegalStateException("Unexpected namespace owner");
      }
      for (int version : List.of(1, 2, 3)) {
        var tsId = TableIdentifier.of(NAMESPACE, "typescript_v" + version);
        var javaId = TableIdentifier.of(NAMESPACE, "java_v" + version);
        Table ts = catalog.loadTable(tsId);
        if ("append".equals(args[2])) {
          assertRows(ts, List.of(1L));
          append(ts, 2L);
          Table created = catalog
            .buildTable(javaId, SCHEMA)
            .withProperty("format-version", String.valueOf(version))
            .create();
          append(created, 4L);
        } else {
          Table java = catalog.loadTable(javaId);
          if (version == 2) {
            assertRows(ts, List.of(1L, 2L, 3L));
            assertRows(java, List.of(4L, 5L, 6L));
            append(java, 7L);
          } else {
            assertRows(ts, List.of(1L, 2L, 3L, 6L));
            assertRows(java, List.of(4L, 5L));
            append(ts, 7L);
          }
        }
      }
    }
  }

  private static void append(Table table, long id) throws Exception {
    var file = table
      .io()
      .newOutputFile(
        table.location() + "/data/java-" + UUID.randomUUID() + ".parquet"
      );
    var writer = Parquet.writeData(file)
      .schema(table.schema())
      .withSpec(table.spec())
      .createWriterFunc(GenericParquetWriter::create)
      .<GenericRecord>build();
    try (writer) {
      var row = GenericRecord.create(table.schema());
      row.setField("id", id);
      writer.write(row);
    }
    table.newAppend().appendFile(writer.toDataFile()).commit();
  }

  private static void assertRows(
    Table table,
    List<Long> expected
  ) throws Exception {
    List<Long> actual = new ArrayList<>();
    try (var rows = IcebergGenerics.read(table).build()) {
      for (var row : rows) actual.add((Long) row.getField("id"));
    }
    actual.sort(Long::compareTo);
    if (!actual.equals(expected)) throw new IllegalStateException(
      "Unexpected Java rows " + actual
    );
  }
}
