import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.avro.generic.IndexedRecord;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.avro.Avro;
import org.apache.iceberg.avro.GenericAvroReader;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.avro.DataWriter;
import org.apache.iceberg.jdbc.JdbcCatalog;
import org.apache.iceberg.types.Types;

public class JdbcTables {

  private static final Namespace NAMESPACE = Namespace.of("shared", "events");
  private static final Schema SCHEMA = new Schema(
    Types.NestedField.required(1, "id", Types.LongType.get())
  );

  public static void main(String[] args) throws Exception {
    try (var catalog = new JdbcCatalog()) {
      catalog.setConf(new Configuration());
      catalog.initialize(
        "shared",
        Map.of(
          "uri",
          "jdbc:sqlite:" + args[0],
          "warehouse",
          args[1],
          "jdbc.schema-version",
          "V1"
        )
      );
      if (
        !"TypeScript".equals(
          catalog.loadNamespaceMetadata(NAMESPACE).get("owner")
        )
      ) {
        throw new IllegalStateException("Unexpected namespace properties");
      }
      for (int version : List.of(1, 2, 3)) {
        var tsId = TableIdentifier.of(NAMESPACE, "typescript_v" + version);
        var javaId = TableIdentifier.of(NAMESPACE, "java_v" + version);
        Table table = catalog.loadTable(tsId);
        if ("append".equals(args[2])) {
          assertRows(table, List.of(1L));
          append(table, 2L);
          var created = catalog
            .buildTable(javaId, SCHEMA)
            .withProperty("format-version", String.valueOf(version))
            .create();
          append(created, 4L);
        } else if ("inspect_batch".equals(args[2])) {
          assertRows(table, List.of(6L));
        } else {
          assertRows(table, List.of(1L, 2L, 3L));
          assertRows(catalog.loadTable(javaId), List.of(4L, 5L));
        }
      }
    }
  }

  private static void append(Table table, long id) throws Exception {
    var file = table
      .io()
      .newOutputFile(
        table.location() + "/data/java-" + UUID.randomUUID() + ".avro"
      );
    var writer = Avro.writeData(file)
      .schema(table.schema())
      .withSpec(table.spec())
      .createWriterFunc(DataWriter::create)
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
    try (var tasks = table.newScan().planFiles()) {
      for (var task : tasks) {
        try (
          var rows = Avro.read(table.io().newInputFile(task.file().location()))
            .project(table.schema())
            .createReaderFunc(GenericAvroReader::create)
            .<IndexedRecord>build()
        ) {
          for (var row : rows) actual.add((Long) row.get(0));
        }
      }
    }
    Collections.sort(actual);
    if (!actual.equals(expected)) throw new IllegalStateException(
      "Unexpected Java rows " + actual
    );
  }
}
