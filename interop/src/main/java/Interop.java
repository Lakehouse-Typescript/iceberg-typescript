import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Path;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import org.apache.datasketches.common.Family;
import org.apache.datasketches.memory.Memory;
import org.apache.datasketches.theta.Sketch;
import org.apache.datasketches.theta.UpdateSketch;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileMetadata;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Files;
import org.apache.iceberg.GenericBlobMetadata;
import org.apache.iceberg.GenericStatisticsFile;
import org.apache.iceberg.ImmutableGenericPartitionStatisticsFile;
import org.apache.iceberg.LocationProviders;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.MetadataTableType;
import org.apache.iceberg.MetadataTableUtils;
import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.PartitionStatistics;
import org.apache.iceberg.PartitionStatsHandler;
import org.apache.iceberg.Partitioning;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SortOrderComparators;
import org.apache.iceberg.StaticTableOperations;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.actions.BinPackRewriteFilePlanner;
import org.apache.iceberg.data.GenericDeleteFilter;
import org.apache.iceberg.data.GenericFileWriterFactory;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.orc.GenericOrcWriter;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.deletes.BaseDVFileWriter;
import org.apache.iceberg.deletes.PositionDelete;
import org.apache.iceberg.encryption.Ciphers;
import org.apache.iceberg.encryption.EncryptedFiles;
import org.apache.iceberg.encryption.EncryptingFileIO;
import org.apache.iceberg.encryption.EncryptionManager;
import org.apache.iceberg.encryption.KeyManagementClient;
import org.apache.iceberg.encryption.NativeEncryptionInputFile;
import org.apache.iceberg.encryption.NativeEncryptionOutputFile;
import org.apache.iceberg.encryption.StandardEncryptionManager;
import org.apache.iceberg.expressions.ExpressionParser;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.formats.FormatModelRegistry;
import org.apache.iceberg.geospatial.GeospatialBound;
import org.apache.iceberg.hadoop.HadoopFileIO;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.LocationProvider;
import org.apache.iceberg.io.OutputFileFactory;
import org.apache.iceberg.orc.ORC;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.parquet.ParquetSchemaUtil;
import org.apache.iceberg.puffin.Blob;
import org.apache.iceberg.puffin.Puffin;
import org.apache.iceberg.puffin.PuffinCompressionCodec;
import org.apache.iceberg.puffin.StandardBlobTypes;
import org.apache.iceberg.transforms.Transforms;
import org.apache.iceberg.util.DateTimeUtil;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.EdgeAlgorithm;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.ByteBuffers;
import org.apache.iceberg.util.TableScanUtil;
import org.apache.iceberg.variants.Variant;
import org.apache.iceberg.variants.VariantValue;
import org.apache.iceberg.variants.Variants;
import org.apache.orc.CompressionKind;
import org.apache.orc.EncryptionAlgorithm;
import org.apache.orc.InMemoryKeystore;
import org.apache.orc.OrcFile;
import org.apache.orc.TypeDescription;
import org.apache.orc.storage.common.type.HiveDecimal;
import org.apache.orc.storage.ql.exec.vector.BytesColumnVector;
import org.apache.orc.storage.ql.exec.vector.DecimalColumnVector;
import org.apache.orc.storage.ql.exec.vector.DoubleColumnVector;
import org.apache.orc.storage.ql.exec.vector.ListColumnVector;
import org.apache.orc.storage.ql.exec.vector.LongColumnVector;
import org.apache.orc.storage.ql.exec.vector.MapColumnVector;
import org.apache.orc.storage.ql.exec.vector.StructColumnVector;
import org.apache.orc.storage.ql.exec.vector.TimestampColumnVector;
import org.apache.orc.storage.ql.io.sarg.PredicateLeaf;
import org.apache.orc.storage.ql.io.sarg.SearchArgumentFactory;
import org.apache.parquet.ParquetReadOptions;
import org.apache.parquet.column.ParquetProperties.WriterVersion;
import org.apache.parquet.column.values.bloomfilter.BloomFilter;
import org.apache.parquet.crypto.FileDecryptionProperties;
import org.apache.parquet.crypto.FileEncryptionProperties;
import org.apache.parquet.crypto.ParquetCipher;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.example.data.simple.convert.GroupRecordConverter;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.util.HadoopInputFile;
import org.apache.parquet.io.ColumnIOFactory;
import org.apache.parquet.io.LocalInputFile;
import org.apache.parquet.io.LocalOutputFile;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.MessageTypeParser;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;

public final class Interop {

  private static final String FIXTURE_MASTER_ID = "java-encryption-fixture";
  private static final List<UUID> UUID_KEYS = List.of(
    UUID.fromString("00000000-0000-4000-8000-000000000001"),
    UUID.fromString("ffffffff-ffff-4fff-8000-000000000001")
  );
  private static final Schema SCHEMA = new Schema(
    Types.NestedField.required(1, "id", Types.LongType.get()),
    Types.NestedField.optional(2, "message", Types.StringType.get())
  );

  public static void main(String[] args) throws Exception {
    if (args[0].equals("transforms")) {
      System.out.println(
        Transforms.bucket(97).bind(Types.LongType.get()).apply(34L)
      );
      System.out.println(
        Transforms.bucket(97)
          .bind(Types.TimestampNanoType.withZone())
          .apply(-1L)
      );
      System.out.println(
        Transforms.truncate(2).bind(Types.StringType.get()).apply("🍵雪三")
      );
      System.out.println(
        Transforms.month().bind(Types.TimestampType.withoutZone()).apply(-1L)
      );
      System.out.println(DateTimeUtil.microsToHours(Long.MIN_VALUE));
      System.out.println(DateTimeUtil.microsToHours(Long.MAX_VALUE));
      return;
    }
    var configuration = new Configuration();
    configuration.set(
      "fs.file.impl",
      "org.apache.hadoop.fs.RawLocalFileSystem"
    );
    var catalog = new HadoopTables(configuration);
    Path path = Path.of(args[1]);
    String root = path.toUri().toString();
    switch (args[0]) {
      case "read-metadata-location" -> {
        var operations = new StaticTableOperations(
          args[2], new HadoopFileIO(configuration)
        );
        var table = new BaseTable(operations, "fixture");
        try (var rows = IcebergGenerics.read(table).build()) {
          for (var row : rows) System.out.println(row.getField("id"));
        }
      }
      case "read-local-literal-path" -> {
        String literal = new org.apache.hadoop.fs.Path(
          "file", null, path.toAbsolutePath().toString()
        ).toString();
        Table table = catalog.load(literal);
        try (var rows = IcebergGenerics.read(table).build()) {
          for (var row : rows) {
            System.out.println(row.getField("id"));
          }
        }
      }
      case "write" -> {
        Table table = catalog.create(
          SCHEMA,
          PartitionSpec.builderFor(SCHEMA).bucket("id", 4).build(),
          Map.of(
            "format-version",
            args[2],
            "write.parquet.compression-codec",
            "zstd"
          ),
          root
        );
        append(
          table,
          path,
          FileFormat.PARQUET,
          9_007_199_254_740_993L,
          "java parquet"
        );
        append(
          table,
          path,
          FileFormat.AVRO,
          -9_223_372_036_854_775_807L,
          "java avro"
        );
      }
      case "write-wide-truncate" -> {
        boolean longType = args.length > 5 && args[5].equals("long");
        var schema = new Schema(
          Types.NestedField.required(
            1, "id", longType ? Types.LongType.get() : Types.IntegerType.get()
          )
        );
        int width = args.length > 4 ? Integer.parseInt(args[4]) : 1_500_000_000;
        var spec = PartitionSpec.builderFor(schema)
          .truncate("id", width).build();
        String version = args.length > 3 ? args[3] : "2";
        var table = catalog.create(
          schema, spec, Map.of("format-version", version), root
        );
        var row = GenericRecord.create(table.schema());
        if (longType) {
          row.setField("id", Long.parseLong(args[2]));
        } else {
          row.setField(
            "id", args.length > 2 ? Integer.parseInt(args[2]) : 1_000_000_000
          );
        }
        table.newFastAppend()
          .appendFile(writeRecordFile(table, path, FileFormat.AVRO, row))
          .commit();
      }
      case "filter-int-rows" -> {
        var table = catalog.load(root);
        for (int i = 2; i < args.length; i++) {
          var filter = Expressions.equal("id", Integer.parseInt(args[i]));
          try (var rows = IcebergGenerics.read(table).where(filter).build()) {
            for (var row : rows) System.out.println(row.getField("id"));
          }
        }
      }
      case "create-wide-sort-order" -> {
        var schema = new Schema(
          Types.NestedField.required(1, "id", Types.IntegerType.get())
        );
        var table = catalog.create(
          schema,
          PartitionSpec.unpartitioned(),
          Map.of("format-version", args.length > 2 ? args[2] : "2"),
          root
        );
        table.replaceSortOrder()
          .asc(Expressions.truncate("id", Integer.MAX_VALUE)).commit();
      }
      case "read-file-sort-orders" -> {
        var table = catalog.load(root);
        try (var tasks = table.newScan().planFiles()) {
          for (var task : tasks) System.out.println(task.file().sortOrderId());
        }
      }
      case "write-uuid-table" -> {
        var schema = new Schema(
          Types.NestedField.required(1, "key", Types.UUIDType.get())
        );
        boolean partitioned = Boolean.parseBoolean(args[3]);
        var spec = partitioned
          ? PartitionSpec.builderFor(schema).identity("key").build()
          : PartitionSpec.unpartitioned();
        var table = catalog.create(
          schema, spec, Map.of("format-version", args[4]), root
        );
        var append = table.newFastAppend();
        var format = FileFormat.fromString(args[2]);
        var rows = UUID_KEYS.stream().map(key -> {
          var row = GenericRecord.create(table.schema());
          row.setField("key", key);
          return row;
        }).toList();
        if (partitioned) {
          for (var row : rows) {
            append.appendFile(writeRecordFile(table, path, format, row));
          }
        } else {
          append.appendFile(writeRecords(table, path, format, rows));
        }
        append.commit();
      }
      case "filter-uuid-keys" -> {
        var table = catalog.load(root);
        for (var key : UUID_KEYS) {
          var predicate = Expressions.equal("key", key);
          try (
            var rows = IcebergGenerics.read(table).where(predicate).build()
          ) {
            for (var row : rows) System.out.println(row.getField("key"));
          }
        }
      }
      case "check-uuid-sort-order" -> {
        var table = catalog.load(root);
        var order = table.sortOrder();
        var compare = SortOrderComparators.forSchema(table.schema(), order);
        try (var tasks = table.newScan().planFiles()) {
          for (var task : tasks) {
            var sortOrderId = task.file().sortOrderId();
            if (!Integer.valueOf(order.orderId()).equals(sortOrderId)) {
              throw new IllegalStateException("Missing UUID sort order");
            }
          }
        }
        try (var rows = IcebergGenerics.read(table).build()) {
          Record previous = null;
          for (var row : rows) {
            if (previous != null && compare.compare(previous, row) > 0) {
              throw new IllegalStateException("Rows violate UUID sort order");
            }
            System.out.println(row.getField("key"));
            previous = row;
          }
        }
      }
      case "write-orc" -> writeOrc(
        catalog,
        path,
        root,
        args[2],
        args.length > 3 ? args[3] : "2"
      );
      case "inspect-orc-decimals" -> inspectOrcDecimals(configuration, path);
      case "write-encrypted-orc" -> writeEncryptedOrc(
        catalog,
        configuration,
        path,
        root
      );
      case "read-native-encrypted-orc" -> readNativeEncryptedOrc(
        configuration,
        path,
        Boolean.parseBoolean(args[2])
      );
      case "orc-fixture-metrics" -> inspectOrcFixtureMetrics(
        configuration,
        path
      );
      case "write-striped-orc" -> writeStripedOrc(configuration, path);
      case "write-legacy-orc" -> writeLegacyOrc(configuration, path);
      case "write-shared-arrow-text" -> {
        boolean mixed = args[4].equals("mixed");
        boolean large = args[4].equals("large");
        boolean small = args[4].equals("small-ascii");
        boolean ascii = small || args[4].equals("ascii");
        int rowsPerFile = large ? 21257 : small ? 767 : 1237;
        var schema = new Schema(
          SCHEMA.columns().get(0),
          SCHEMA.columns().get(1),
          Types.NestedField.optional(3, "score", Types.IntegerType.get()),
          Types.NestedField.required(4, "ordinal", Types.IntegerType.get())
        );
        var table = catalog.create(
          schema,
          PartitionSpec.unpartitioned(),
          Map.of(
            "format-version",
            "2",
            "write.parquet.compression-codec",
            "snappy",
            "write.parquet.page-version",
            args[2],
            "write.parquet.page-row-limit",
            large ? "8192" : ascii ? "317" : "19",
            "write.parquet.row-group-check-min-record-count",
            "1",
            "write.parquet.row-group-check-max-record-count",
            "4",
            "write.parquet.dict-size-bytes",
            mixed ? "150" : "2097152",
            "write.parquet.dict-encoding-enabled.column.message",
            args[3],
            "write.parquet.dict-encoding-enabled.column.score",
            args[3],
            "write.parquet.dict-encoding-enabled.column.ordinal",
            Boolean.toString(!ascii)
          ),
          root
        );
        String[] messages = {
          null,
          "",
          "café",
          "🍵雪",
          "A" + (char) 0 + "B",
          Character.toString(0xfeff) + "déjà",
          "e" + (char) 0x301,
          "plain text",
        };
        Integer[] scores = {
          Integer.MIN_VALUE,
          -7,
          null,
          42,
          Integer.MAX_VALUE,
        };
        var append = table.newFastAppend();
        for (int file = 0; file < 3; file++) {
          var rows = new ArrayList<Record>();
          for (
            long id = (long) rowsPerFile * file;
            id < (long) rowsPerFile * (file + 1);
            id++
          ) {
            var row = GenericRecord.create(table.schema());
            row.setField("id", id);
            String message = messages[(int) (id % messages.length)];
            if (mixed && id % rowsPerFile >= 611 && message != null) message =
              id + "-" + "雪".repeat(64);
            if (ascii && message != null) {
              message = "shared-prefix/" + id;
              if (small && id % rowsPerFile >= 650) message += "雪";
            }
            if (large && message != null) message = "雪-" + (id % 131);
            row.setField("message", message);
            row.setField("score", scores[(int) (id % scores.length)]);
            row.setField(
              "ordinal",
              id == 0
                ? Integer.MIN_VALUE
                : id == 1
                  ? Integer.MAX_VALUE
                  : (int) id
            );
            rows.add(row);
          }
          append.appendFile(
            writeRecords(table, path, FileFormat.PARQUET, rows)
          );
        }
        append.commit();
      }
      case "scan-shared-arrow-scores" -> {
        var predicate = Expressions.or(
          Expressions.equal("score", Integer.parseInt(args[2])),
          Expressions.equal("score", Integer.parseInt(args[3]))
        );
        try (
          var rows = IcebergGenerics.read(catalog.load(root))
            .where(predicate)
            .select("id")
            .build()
        ) {
          for (var row : rows) System.out.println(row.getField("id"));
        }
      }
      case "write-bloom-parquet" -> writeBloomParquet(
        catalog,
        path,
        root,
        args[2]
      );
      case "verify-parquet-blooms" -> verifyParquetBlooms(catalog.load(root));
      case "write-parquet-column-settings" -> writeParquetColumnSettings(
        catalog,
        path,
        root,
        args.length > 2 ? args[2] : "v1",
        args.length > 3 && args[3].equals("pad"),
        args.length > 4 && args[4].equals("checksums")
      );
      case "verify-parquet-page-checksums" -> {
        var options = ParquetReadOptions.builder()
          .usePageChecksumVerification()
          .build();
        try (
          var reader = ParquetFileReader.open(new LocalInputFile(path), options)
        ) {
          for (
            var group = reader.readNextRowGroup();
            group != null;
            group = reader.readNextRowGroup()
          ) {
            group.close();
          }
        }
      }
      case "plan-task-groups" -> {
        var scan = catalog.load(root).newScan();
        try (
          var groups = TableScanUtil.planTaskGroups(
            scan.planFiles(),
            Long.parseLong(args[2]),
            Integer.parseInt(args[3]),
            Long.parseLong(args[4])
          )
        ) {
          for (var group : groups) {
            System.out.println("group");
            for (var task : group.tasks()) {
              System.out.println(
                task.file().location() +
                  "\t" +
                  task.start() +
                  "\t" +
                  task.length()
              );
            }
          }
        }
      }
      case "read-parquet-range" -> {
        long start = Long.parseLong(args[2]);
        long length = Long.parseLong(args[3]);
        var options = ParquetReadOptions.builder()
          .withRange(start, Math.addExact(start, length))
          .build();
        try (
          var reader = ParquetFileReader.open(new LocalInputFile(path), options)
        ) {
          var schema = reader.getFileMetaData().getSchema();
          var columns = new ColumnIOFactory().getColumnIO(schema);
          for (
            var group = reader.readNextRowGroup();
            group != null;
            group = reader.readNextRowGroup()
          ) {
            try {
              var records = columns.getRecordReader(
                group,
                new GroupRecordConverter(schema)
              );
              for (
                long row = 0;
                row < group.getRowCount();
                row++
              ) System.out.println(records.read().getLong("id", 0));
            } finally {
              group.close();
            }
          }
        }
      }
      case "read-parquet-column-settings" -> readParquetColumnSettings(
        catalog.load(root)
      );
      case "write-indexed-orc" -> writeIndexedOrc(
        configuration,
        path,
        CompressionKind.valueOf(args[2]),
        Boolean.parseBoolean(args[3]),
        args.length > 4 && Boolean.parseBoolean(args[4])
      );
      case "merge-orc-fixtures" -> mergeOrcFixtures(
        configuration,
        path,
        Arrays.copyOfRange(args, 2, args.length)
      );
      case "write-encrypted-orc-lineage" -> writeEncryptedOrcLineage(
        catalog,
        configuration,
        path,
        root
      );
      case "write-encrypted-orc-deletes" -> writeEncryptedOrcDeletes(
        catalog.load(root),
        configuration,
        path,
        args[2]
      );
      case "encrypt-orc-partition-statistics" -> encryptOrcPartitionStatistics(
        catalog.load(root),
        configuration,
        path
      );
      case "write-temporal-defaults" -> {
        var date = Expressions.lit(Integer.MAX_VALUE);
        var micros = Expressions.lit(Long.MAX_VALUE);
        var nanos = Expressions.lit("1969-12-31T23:59:59.999999999+00:00");
        var schema = new Schema(
          Types.NestedField.required(1, "id", Types.LongType.get()),
          Types.NestedField.optional("date")
            .withId(2)
            .ofType(Types.DateType.get())
            .withInitialDefault(date)
            .withWriteDefault(date)
            .build(),
          Types.NestedField.optional("micro")
            .withId(3)
            .ofType(Types.TimestampType.withoutZone())
            .withInitialDefault(micros)
            .withWriteDefault(micros)
            .build(),
          Types.NestedField.optional("nano")
            .withId(4)
            .ofType(Types.TimestampNanoType.withZone())
            .withInitialDefault(nanos)
            .withWriteDefault(nanos)
            .build()
        );
        catalog.create(
          schema,
          PartitionSpec.unpartitioned(),
          Map.of("format-version", "3"),
          root
        );
      }
      case "inspect-temporal-defaults" -> {
        for (var field : catalog.load(root).schema().columns()) {
          if (field.initialDefault() != null) {
            System.out.println(
              field.name() +
                "\t" +
                field.initialDefault() +
                "\t" +
                field.writeDefault()
            );
          }
        }
      }
      case "inspect-signed-zero-map" -> {
        var table = catalog.load(root);
        var lines = new ArrayList<String>();
        try (var rows = IcebergGenerics.read(table).build()) {
          for (var row : rows) {
            var map = (Map<?, ?>) row.getField("items");
            lines.add(
              row.getField("id") + "\t" + map.get(-0.0) + "\t" + map.get(0.0)
            );
          }
        }
        lines.stream().sorted().forEach(System.out::println);
      }
      case "write-promotion-dates" -> {
        var schema = new Schema(
          Types.NestedField.required(1, "id", Types.LongType.get()),
          Types.NestedField.required(2, "event_date", Types.DateType.get())
        );
        var table = catalog.create(
          schema,
          PartitionSpec.unpartitioned(),
          Map.of("format-version", "3"),
          root
        );
        var append = table.newFastAppend();
        var formats = List.of(
          FileFormat.AVRO,
          FileFormat.PARQUET,
          FileFormat.ORC
        );
        for (int i = 0; i < formats.size(); i++) {
          var row = GenericRecord.create(table.schema());
          row.setField("id", (long) i + 1);
          row.setField("event_date", LocalDate.ofEpochDay(i - 1));
          append.appendFile(writeRecordFile(table, path, formats.get(i), row));
        }
        append.commit();
      }
      case "inspect-promotion-timestamps" -> {
        var table = catalog.load(root);
        var rows = new TreeMap<Long, String>();
        try (var records = IcebergGenerics.read(table).build()) {
          for (var row : records) {
            rows.put(
              (long) row.getField("id"),
              row.getField("event_date").toString()
            );
          }
        }
        rows.forEach((id, timestamp) ->
          System.out.println(id + "\t" + timestamp)
        );
      }
      case "inspect-orc-timestamps" -> {
        try (var rows = IcebergGenerics.read(catalog.load(root)).build()) {
          for (var row : rows) {
            System.out.println(
              row.getField("local") +
                "\t" +
                row.getField("instant") +
                "\t" +
                row.getField("nested")
            );
          }
        }
      }
      case "write-partition-statistics" -> {
        var table = catalog.load(root);
        boolean orc = args[2].equals("orc");
        table
          .updateProperties()
          .set(TableProperties.DEFAULT_FILE_FORMAT, orc ? "avro" : args[2])
          .commit();
        var file = PartitionStatsHandler.computeAndWriteStatsFile(table);
        table.updatePartitionStatistics().setPartitionStatistics(file).commit();
        if (orc) writeOrcPartitionStatistics(table, path);
      }
      case "inspect-partition-statistics" -> {
        var table = catalog.load(root);
        try (var statistics = table.newPartitionStatisticsScan().scan()) {
          for (var row : statistics) {
            System.out.println(
              row.specId() +
                "\t" +
                row.partition().get(0, Object.class) +
                "\t" +
                row.dataRecordCount() +
                "\t" +
                row.dataFileCount() +
                "\t" +
                row.totalRecords() +
                "\t" +
                row.dvCount()
            );
          }
        }
      }
      case "write-theta-statistics" -> {
        var table = catalog.load(root);
        var snapshot = table.currentSnapshot();
        var columns =
          args.length > 2
            ? Arrays.asList(args).subList(2, args.length)
            : List.of("id");
        var fields = columns.stream().map(table.schema()::findField).toList();
        var sketches = fields
          .stream()
          .map(field -> UpdateSketch.builder().setFamily(Family.ALPHA).build())
          .toList();
        try (
          var rows = IcebergGenerics.read(table)
            .select(columns.toArray(String[]::new))
            .build()
        ) {
          for (var row : rows) {
            for (int i = 0; i < fields.size(); i++) {
              var field = fields.get(i);
              sketches
                .get(i)
                .update(
                  Conversions.toByteBuffer(
                    field.type(),
                    row.getField(field.name())
                  )
                );
            }
          }
        }
        var output = Files.localOutput(
          path
            .resolve("metadata")
            .resolve("java-theta-" + UUID.randomUUID() + ".puffin")
            .toFile()
        );
        var writer = Puffin.write(output).createdBy("Iceberg Java").build();
        try (writer) {
          for (int i = 0; i < fields.size(); i++) {
            var compact = sketches.get(i).compact();
            writer.add(
              new Blob(
                StandardBlobTypes.APACHE_DATASKETCHES_THETA_V1,
                List.of(fields.get(i).fieldId()),
                snapshot.snapshotId(),
                snapshot.sequenceNumber(),
                ByteBuffer.wrap(compact.toByteArray()),
                PuffinCompressionCodec.ZSTD,
                Map.of("ndv", String.valueOf((long) compact.getEstimate()))
              )
            );
          }
        }
        table
          .updateStatistics()
          .setStatistics(
            new GenericStatisticsFile(
              snapshot.snapshotId(),
              output.location(),
              writer.fileSize(),
              writer.footerSize(),
              GenericBlobMetadata.from(writer.writtenBlobsMetadata())
            )
          )
          .commit();
      }
      case "inspect-theta-statistics" -> {
        var table = catalog.load(root);
        var statistics = table
          .statisticsFiles()
          .stream()
          .filter(
            file -> file.snapshotId() == table.currentSnapshot().snapshotId()
          )
          .findFirst()
          .orElseThrow();
        var input = table.io().newInputFile(statistics.path());
        long size = statistics.fileSizeInBytes();
        if (args.length > 2) {
          var key = java.util.Base64.getDecoder().decode(args[2]);
          input = withEncryption(table)
            .encryption()
            .decrypt(EncryptedFiles.encryptedInput(input, key));
          size = input.getLength();
        }
        try (
          var reader = Puffin.read(input)
            .withFileSize(size)
            .withFooterSize(statistics.fileFooterSizeInBytes())
            .build()
        ) {
          for (var item : reader.readAll(reader.fileMetadata().blobs())) {
            var sketch = Sketch.wrap(
              Memory.wrap(item.second(), ByteOrder.LITTLE_ENDIAN)
            );
            System.out.println(
              item.first().type() +
                "\t" +
                item.first().properties().get("ndv") +
                "\t" +
                (long) sketch.getEstimate()
            );
          }
        }
      }
      case "write-encrypted" -> {
        var raw = catalog.create(
          SCHEMA,
          PartitionSpec.unpartitioned(),
          Map.of(
            "format-version",
            "3",
            "encryption.key-id",
            FIXTURE_MASTER_ID,
            "write.avro.compression-codec",
            "uncompressed"
          ),
          root
        );
        var table = withEncryption(raw);
        writeEncryptedAvro(table, path);
        delete(table, path, FileFormat.AVRO, FileFormat.AVRO);
      }
      case "write-encrypted-parquet", "write-ctr-parquet" -> {
        var schema = new Schema(
          SCHEMA.columns().get(0),
          SCHEMA.columns().get(1),
          Types.NestedField.required(3, "payload", Types.BinaryType.get()),
          Types.NestedField.optional(
            4,
            "numbers",
            Types.ListType.ofOptional(5, Types.LongType.get())
          )
        );
        var table = withEncryption(
          catalog.create(
            schema,
            PartitionSpec.unpartitioned(),
            Map.of(
              "format-version",
              "3",
              "encryption.key-id",
              FIXTURE_MASTER_ID,
              "write.parquet.page-version",
              args[2],
              "write.parquet.page-row-limit",
              "32",
              "write.parquet.row-group-size-bytes",
              "65536",
              "write.parquet.compression-codec",
              "zstd"
            ),
            root
          )
        );
        if (args[0].equals("write-ctr-parquet")) {
          writeCtrParquet(
            table,
            path,
            args[2].equals("v2")
              ? WriterVersion.PARQUET_2_0
              : WriterVersion.PARQUET_1_0
          );
        } else {
          writeEncryptedParquet(table, path);
        }
      }
      case "write-variants" -> {
        var schema = new Schema(
          SCHEMA.columns().get(0),
          Types.NestedField.optional(2, "payload", Types.VariantType.get())
        );
        var table = catalog.create(
          schema,
          PartitionSpec.unpartitioned(),
          Map.of("format-version", "3"),
          root
        );
        writeVariants(table, path);
      }
      case "write-variant-bounds" -> {
        var schema = new Schema(
          SCHEMA.columns().get(0),
          Types.NestedField.optional(2, "payload", Types.VariantType.get())
        );
        var table = catalog.create(
          schema,
          PartitionSpec.unpartitioned(),
          Map.of(
            "format-version",
            "3",
            "write.parquet.shred-variants",
            "true",
            "write.metadata.metrics.default",
            "full"
          ),
          root
        );
        var data = path.resolve("data").resolve("variant-bounds.parquet");
        java.nio.file.Files.createDirectories(data.getParent());
        var factory = new GenericFileWriterFactory.Builder(table)
          .dataFileFormat(FileFormat.PARQUET)
          .build();
        var writer = factory.newDataWriter(
          table.encryption().encrypt(Files.localOutput(data.toFile())),
          table.spec(),
          null
        );
        try (writer) {
          for (int id = 1; id <= 3; id++) {
            var row = GenericRecord.create(schema);
            row.setField("id", (long) id);
            row.setField(
              "payload",
              Variant.of(
                Variants.emptyMetadata(),
                Variants.of(9_007_199_254_740_992L + id)
              )
            );
            writer.write(row);
          }
        }
        table.newAppend().appendFile(writer.toDataFile()).commit();
      }
      case "read-native-page-index" -> {
        var raw = catalog.load(root);
        var table = raw.properties().containsKey("encryption.key-id")
          ? withEncryption(raw)
          : raw;
        try (var files = table.newScan().planFiles()) {
          var data = files.iterator().next().file();
          var input = HadoopInputFile.fromPath(
            new org.apache.hadoop.fs.Path(data.location()),
            new Configuration()
          );
          try (
            var reader = ParquetFileReader.open(
              input,
              parquetReadOptions(table, data)
            )
          ) {
            var columns = reader.getFooter().getBlocks().get(0).getColumns();
            var score = columns
              .stream()
              .filter(column ->
                column.getPath().toDotString().equals("details.score")
              )
              .findFirst()
              .orElseThrow();
            var offsets = reader.readOffsetIndex(score);
            var bounds = reader.readColumnIndex(score);
            if (
              offsets == null ||
              bounds == null ||
              offsets.getPageCount() != bounds.getMinValues().size()
            ) {
              throw new IllegalStateException(
                "Missing score page bounds or offsets"
              );
            }
            int matches = 0;
            for (int i = 0; i < offsets.getPageCount(); i++) {
              if (bounds.getNullPages().get(i)) continue;
              int min = bounds
                .getMinValues()
                .get(i)
                .duplicate()
                .order(ByteOrder.LITTLE_ENDIAN)
                .getInt();
              int max = bounds
                .getMaxValues()
                .get(i)
                .duplicate()
                .order(ByteOrder.LITTLE_ENDIAN)
                .getInt();
              if (min <= 147 && max >= 147) matches++;
            }
            System.out.println(
              "index\t" + offsets.getPageCount() + "\t" + matches
            );
          }
        }
        try (
          var rows = IcebergGenerics.read(table)
            .where(Expressions.equal("details.score", 147))
            .select("id", "details.score", "label", "flag", "samples")
            .build()
        ) {
          for (var row : rows) {
            var details = (Record) row.getField("details");
            System.out.println(
              "row\t" +
                row.getField("id") +
                "\t" +
                details.getField("score") +
                "\t" +
                row.getField("label") +
                "\t" +
                row.getField("flag") +
                "\t" +
                row.getField("samples")
            );
          }
        }
      }
      case "write-encrypted-page-index" -> writeEncryptedPageIndex(
        catalog,
        path,
        root,
        args[2],
        args[3]
      );
      case "write-page-index" -> {
        var schema = new Schema(
          SCHEMA.columns().get(0),
          Types.NestedField.optional(2, "score", Types.IntegerType.get()),
          Types.NestedField.required(3, "payload", Types.BinaryType.get())
        );
        var table = catalog.create(
          schema,
          PartitionSpec.unpartitioned(),
          Map.of(
            "format-version",
            "3",
            "write.metadata.metrics.default",
            "counts",
            "write.parquet.compression-codec",
            "uncompressed",
            "write.parquet.page-version",
            args[2],
            "write.parquet.row-group-size-bytes",
            "4000000",
            "write.parquet.page-size-bytes",
            "17000",
            "write.parquet.page-row-limit",
            "16",
            "write.parquet.dict-size-bytes",
            "1",
            "write.parquet.row-group-check-min-record-count",
            "1",
            "write.parquet.row-group-check-max-record-count",
            "8"
          ),
          root
        );
        var rows = new ArrayList<Record>();
        for (int i = 0; i < 256; i++) {
          var row = GenericRecord.create(schema);
          row.setField("id", (long) i);
          row.setField("score", i >= 16 && i < 32 ? null : i);
          row.setField("payload", ByteBuffer.allocate(4096).putInt(0, i));
          rows.add(row);
        }
        table
          .newAppend()
          .appendFile(writeRecords(table, path, FileFormat.PARQUET, rows))
          .commit();
      }
      case "write-variant-page-index" -> {
        var schema = new Schema(
          SCHEMA.columns().get(0),
          Types.NestedField.required(2, "details", Types.VariantType.get()),
          Types.NestedField.required(3, "payload", Types.BinaryType.get())
        );
        var table = catalog.create(
          schema,
          PartitionSpec.unpartitioned(),
          Map.of(
            "format-version",
            "3",
            "write.metadata.metrics.default",
            "counts",
            "write.parquet.compression-codec",
            "uncompressed",
            "write.parquet.page-version",
            args[2],
            "write.parquet.row-group-size-bytes",
            "4000000",
            "write.parquet.page-size-bytes",
            "17000",
            "write.parquet.page-row-limit",
            "16",
            "write.parquet.dict-size-bytes",
            "1024",
            "write.parquet.row-group-check-min-record-count",
            "1",
            "write.parquet.row-group-check-max-record-count",
            "8"
          ),
          root
        );
        var data = path.resolve("data").resolve("variant-indexed.parquet");
        java.nio.file.Files.createDirectories(data.getParent());
        var type = MessageTypeParser.parseMessageType(
          """
          message variant {
            optional group typed_value {
              required group score { optional binary value; optional int64 \
          typed_value; }
            }
          }
          """
        ).getType("typed_value");
        var metadata = Variants.metadata("score");
        DataWriter<Record> writer = Parquet.writeData(
          Files.localOutput(data.toFile())
        )
          .forTable(table)
          .variantShreddingFunc((id, name) -> type)
          .createWriterFunc(GenericParquetWriter::create)
          .build();
        try (writer) {
          for (int id = 0; id < 256; id++) {
            var row = GenericRecord.create(schema);
            var object = Variants.object(metadata);
            if (id == 233) {
              object.put("score", Variants.of(147));
            } else {
              object.put("score", Variants.of((long) id));
            }
            row.setField("id", (long) id);
            row.setField("details", Variant.of(metadata, object));
            row.setField("payload", ByteBuffer.allocate(4096).putInt(0, id));
            writer.write(row);
          }
        }
        table.newAppend().appendFile(writer.toDataFile()).commit();
      }
      case "write-variant-row-groups" -> {
        var schema = new Schema(
          SCHEMA.columns().get(0),
          Types.NestedField.optional(2, "payload", Types.VariantType.get()),
          Types.NestedField.required(3, "padding", Types.StringType.get())
        );
        var table = catalog.create(
          schema,
          PartitionSpec.unpartitioned(),
          Map.of(
            "format-version",
            "3",
            "write.metadata.metrics.default",
            "counts",
            "write.parquet.shred-variants",
            "true",
            "write.parquet.page-version",
            args[2],
            "write.parquet.compression-codec",
            "uncompressed",
            "write.parquet.row-group-size-bytes",
            "8192",
            "write.parquet.row-group-check-min-record-count",
            "1",
            "write.parquet.row-group-check-max-record-count",
            "8"
          ),
          root
        );
        var data = path.resolve("data").resolve("variant-groups.parquet");
        java.nio.file.Files.createDirectories(data.getParent());
        var factory = new GenericFileWriterFactory.Builder(table)
          .dataFileFormat(FileFormat.PARQUET)
          .build();
        var writer = factory.newDataWriter(
          table.encryption().encrypt(Files.localOutput(data.toFile())),
          table.spec(),
          null
        );
        try (writer) {
          for (long id = 0; id < 96; id++) {
            var row = GenericRecord.create(schema);
            row.setField("id", id);
            row.setField(
              "payload",
              Variant.of(Variants.emptyMetadata(), Variants.of(id))
            );
            row.setField("padding", "a".repeat(1024) + id);
            writer.write(row);
          }
        }
        table.newAppend().appendFile(writer.toDataFile()).commit();
      }
      case "write-variant-projection" -> {
        var eventType = Types.StructType.of(
          Types.NestedField.optional(2, "payload", Types.VariantType.get())
        );
        var schema = new Schema(
          SCHEMA.columns().get(0),
          Types.NestedField.optional(3, "event", eventType)
        );
        var table = catalog.create(
          schema,
          PartitionSpec.unpartitioned(),
          Map.of(
            "format-version",
            "3",
            "write.metadata.metrics.default",
            "counts",
            "write.parquet.page-version",
            "v2",
            "write.parquet.compression-codec",
            "uncompressed",
            "write.parquet.row-group-size-bytes",
            "48000",
            "write.parquet.row-group-check-min-record-count",
            "1",
            "write.parquet.row-group-check-max-record-count",
            "8"
          ),
          root
        );
        var type = MessageTypeParser.parseMessageType(
          """
          message variant {
            optional group typed_value {
              required group debug { optional binary value; optional binary \
          typed_value; }
              required group score { optional binary value; optional int64 \
          typed_value; }
            }
          }
          """
        ).getType("typed_value");
        var metadata = Variants.metadata("debug", "score");
        var data = path.resolve("data").resolve("variant-projection.parquet");
        java.nio.file.Files.createDirectories(data.getParent());
        DataWriter<Record> writer = Parquet.writeData(
          Files.localOutput(data.toFile())
        )
          .forTable(table)
          .variantShreddingFunc((id, name) -> type)
          .createWriterFunc(GenericParquetWriter::create)
          .build();
        try (writer) {
          for (long id = 0; id < 96; id++) {
            var object = Variants.object(metadata);
            object.put(
              "debug",
              Variants.of(ByteBuffer.allocate(4096).putLong(0, id))
            );
            object.put("score", id == 70 ? Variants.of(47) : Variants.of(id));
            var event = GenericRecord.create(eventType);
            event.setField("payload", Variant.of(metadata, object));
            var row = GenericRecord.create(schema);
            row.setField("id", id);
            row.setField("event", id == 48 ? null : event);
            writer.write(row);
          }
        }
        table.newAppend().appendFile(writer.toDataFile()).commit();
      }
      case "inspect-variant-bounds" -> {
        var table = catalog.load(root);
        var variant = Types.VariantType.get();
        int id = table.schema().findField("payload").fieldId();
        var rows = new ArrayList<String>();
        try (var tasks = table.newScan().includeColumnStats().planFiles()) {
          for (var task : tasks) {
            var file = task.file();
            Variant low =
              file.lowerBounds() == null
                ? null
                : Conversions.fromByteBuffer(
                    variant,
                    file.lowerBounds().get(id)
                  );
            Variant high =
              file.upperBounds() == null
                ? null
                : Conversions.fromByteBuffer(
                    variant,
                    file.upperBounds().get(id)
                  );
            rows.add(
              file.format() +
                "\t" +
                (low == null ? "null" : describeVariant(low.value())) +
                "\t" +
                (high == null ? "null" : describeVariant(high.value()))
            );
          }
        }
        rows.sort(String::compareTo);
        rows.forEach(System.out::println);
      }
      case "inspect-variants", "inspect-encrypted-variants" -> {
        Table table = catalog.load(root);
        var rows = new TreeMap<Long, String>();
        var reader = IcebergGenerics.read(table);
        if (args.length > 2) reader.where(
          ExpressionParser.fromJson(args[2], table.schema())
        );
        try (
          var records = args[0].equals("inspect-encrypted-variants")
            ? CloseableIterable.withNoopClose(
                encryptedRows(withEncryption(table))
              )
            : reader.build()
        ) {
          for (Record record : records) {
            var payload = (Variant) record.getField("payload");
            rows.put(
              (Long) record.getField("id"),
              payload == null ? "SQL_NULL" : describeVariant(payload.value())
            );
          }
        }
        rows.forEach((id, value) -> System.out.println(id + "\t" + value));
      }
      case "write-geospatial" -> {
        var schema = new Schema(
          SCHEMA.columns().get(0),
          Types.NestedField.optional(
            2,
            "planar",
            Types.GeometryType.of("EPSG:3857")
          ),
          Types.NestedField.optional(
            3,
            "geodesic",
            Types.GeographyType.of("EPSG:4326", EdgeAlgorithm.KARNEY)
          )
        );
        var table = catalog.create(
          schema,
          PartitionSpec.unpartitioned(),
          Map.of("format-version", "3"),
          root
        );
        writeGeospatial(table, path, FileFormat.PARQUET, 0L);
        writeGeospatial(table, path, FileFormat.AVRO, 2L);
      }
      case "create-geospatial-identifiers" -> {
        var schema = new Schema(
          List.of(
            SCHEMA.columns().get(0),
            Types.NestedField.required(
              2, "planar", Types.GeometryType.of("OGC:CRS84")
            ),
            Types.NestedField.required(
              3, "geodesic", Types.GeographyType.of("OGC:CRS84")
            )
          ),
          Set.of(2, 3)
        );
        catalog.create(
          schema,
          PartitionSpec.unpartitioned(),
          Map.of("format-version", "3"),
          root
        );
      }
      case "inspect-geospatial" -> {
        var rows = new TreeMap<Long, String>();
        try (var records = IcebergGenerics.read(catalog.load(root)).build()) {
          for (Record record : records) {
            rows.put(
              (Long) record.getField("id"),
              geospatialHex(record, "planar") +
                "\t" +
                geospatialHex(record, "geodesic")
            );
          }
        }
        rows.forEach((id, value) -> System.out.println(id + "\t" + value));
      }
      case "inspect-geospatial-bounds" -> {
        var table = catalog.load(root);
        var output = new TreeMap<Long, String>();
        try (var tasks = table.newScan().includeColumnStats().planFiles()) {
          for (var task : tasks) {
            var file = task.file();
            var bounds = file.lowerBounds();
            if (
              bounds == null || !bounds.containsKey(2) || !bounds.containsKey(3)
            ) {
              continue;
            }
            var geometry = (GeospatialBound) Conversions.fromByteBuffer(
              table.schema().findType(2),
              bounds.get(2)
            );
            var geography = (GeospatialBound) Conversions.fromByteBuffer(
              table.schema().findType(3),
              bounds.get(3)
            );
            output.put(
              file.dataSequenceNumber(),
              geometry.x() +
                "\t" +
                geometry.y() +
                "\t" +
                geography.x() +
                "\t" +
                geography.y() +
                "\t" +
                geography.z() +
                "\t" +
                geography.m()
            );
          }
        }
        output.forEach((sequence, bounds) ->
          System.out.println(sequence + "\t" + bounds)
        );
      }
      case "write-planning" -> {
        Table table = catalog.create(
          SCHEMA,
          PartitionSpec.builderFor(SCHEMA).bucket("id", 4).build(),
          Map.of(
            "format-version",
            "2",
            TableProperties.DEFAULT_WRITE_METRICS_MODE,
            "none"
          ),
          root
        );
        append(table, path, FileFormat.PARQUET, 1L, "match");
        append(table, path, FileFormat.PARQUET, 2L, "bucket collision");
        append(table, path, FileFormat.PARQUET, 3L, "different bucket");
      }
      case "write-nested" -> {
        var info = Types.StructType.of(
          Types.NestedField.required(3, "code", Types.StringType.get()),
          Types.NestedField.optional(5, "blob", Types.BinaryType.get()),
          Types.NestedField.required(4, "score", Types.IntegerType.get())
        );
        var schema = new Schema(
          Types.NestedField.required(1, "id", Types.LongType.get()),
          Types.NestedField.optional(2, "info", info)
        );
        var spec = PartitionSpec.builderFor(schema)
          .identity("info.code", "code_partition")
          .build();
        var table = catalog.create(
          schema,
          spec,
          Map.of(
            "format-version",
            args.length > 2 ? args[2] : "3",
            "write.parquet.compression-codec",
            "uncompressed"
          ),
          root
        );
        var formats = List.of(
          FileFormat.PARQUET,
          FileFormat.ORC,
          FileFormat.AVRO,
          FileFormat.PARQUET
        );
        for (int i = 0; i < formats.size(); i++) {
          var row = GenericRecord.create(schema);
          row.setField("id", (long) i + 1);
          if (i < 3) {
            var struct = GenericRecord.create(info);
            struct.setField("code", i < 2 ? "match" : "skip");
            struct.setField("blob", ByteBuffer.allocate(24576).putInt(0, i));
            struct.setField("score", i == 2 ? 0 : i * 10);
            row.setField("info", struct);
          }
          table
            .newAppend()
            .appendFile(writeRecordFile(table, path, formats.get(i), row))
            .commit();
        }
      }
      case "scan-nested" -> {
        var table = catalog.load(root);
        var predicate = Expressions.equal("info.code", args[2]);
        try (var tasks = table.newScan().filter(predicate).planFiles()) {
          for (var task : tasks)
            System.out.println("file\t" + task.file().location());
        }
        try (
          var rows = IcebergGenerics.read(table)
            .where(predicate)
            .select("id", "info.score")
            .build()
        ) {
          for (var row : rows) {
            var info = (Record) row.getField("info");
            System.out.println(
              "row\t" + row.getField("id") + "\t" + info.getField("score")
            );
          }
        }
      }
      case "write-packed-nested" -> {
        var profile = Types.StructType.of(
          Types.NestedField.required(3, "tag", Types.StringType.get()),
          Types.NestedField.required(4, "rank", Types.IntegerType.get())
        );
        var schema = new Schema(
          Types.NestedField.required(1, "id", Types.IntegerType.get()),
          Types.NestedField.optional(2, "profile", profile),
          Types.NestedField.optional(
            5,
            "labels",
            Types.ListType.ofOptional(6, Types.StringType.get())
          ),
          Types.NestedField.required(
            7,
            "keys",
            Types.ListType.ofRequired(8, Types.StringType.get())
          )
        );
        var table = catalog.create(
          schema,
          PartitionSpec.unpartitioned(),
          Map.of(
            "format-version",
            "3",
            "write.parquet.compression-codec",
            "snappy",
            "write.parquet.page-version",
            args[2],
            "write.parquet.page-row-limit",
            "37",
            "write.parquet.row-group-check-min-record-count",
            "1",
            "write.parquet.row-group-check-max-record-count",
            "4"
          ),
          root
        );
        var append = table.newFastAppend();
        for (int file = 0; file < 3; file++) {
          var rows = new ArrayList<Record>();
          for (int id = file * 173; id < (file + 1) * 173; id++) {
            var row = GenericRecord.create(schema);
            row.setField("id", id);
            if (id % 5 != 0) {
              var data = GenericRecord.create(profile);
              data.setField("tag", id % 3 == 0 ? "" : "雪-" + (id % 7));
              data.setField("rank", -id);
              row.setField("profile", data);
            }
            if (id % 7 != 0) {
              row.setField(
                "labels",
                id % 11 == 0
                  ? List.of()
                  : Arrays.asList(
                      null,
                      id % 3 == 0 ? "" : "🍵-" + (id % 13),
                      null
                    )
              );
            }
            row.setField(
              "keys",
              id % 3 == 0 ? List.of() : List.of("", "é-" + (id % 17))
            );
            rows.add(row);
          }
          append.appendFile(
            writeRecords(
              table,
              path,
              file == 1 ? FileFormat.AVRO : FileFormat.PARQUET,
              rows
            )
          );
        }
        append.commit();
      }
      case "inspect-nested-equality" -> {
        var table = catalog.load(root);
        try (
          var rows = IcebergGenerics.read(table)
            .select("id", "info.score")
            .build()
        ) {
          for (var row : rows) System.out.println(row.getField("id"));
        }
      }
      case "write-metrics" -> {
        var info = Types.StructType.of(
          Types.NestedField.required(3, "code", Types.StringType.get()),
          Types.NestedField.optional(4, "score", Types.IntegerType.get()),
          Types.NestedField.required(5, "data", Types.BinaryType.get())
        );
        var schema = new Schema(
          Types.NestedField.required(1, "id", Types.LongType.get()),
          Types.NestedField.optional(2, "info", info),
          Types.NestedField.optional(6, "secret", Types.StringType.get())
        );
        var table = catalog.create(
          schema,
          PartitionSpec.unpartitioned(),
          Map.of(
            "format-version",
            "3",
            "write.metadata.metrics.default",
            "truncate(2)",
            "write.metadata.metrics.column.info.score",
            "counts",
            "write.metadata.metrics.column.secret",
            "none"
          ),
          root
        );
        var first = GenericRecord.create(schema);
        first.setField("id", 1L);
        first.setField("secret", "one");
        var struct = GenericRecord.create(info);
        struct.setField("code", "a" + Character.toString(0x10FFFF) + "tail");
        struct.setField("score", 42);
        struct.setField(
          "data",
          ByteBuffer.wrap(new byte[] { 97, (byte) 255, 101 })
        );
        first.setField("info", struct);
        var second = GenericRecord.create(schema);
        second.setField("id", 2L);
        second.setField("secret", "two");
        table
          .newAppend()
          .appendFile(
            writeRecords(
              table,
              path,
              FileFormat.PARQUET,
              List.of(first, second)
            )
          )
          .commit();
      }
      case "plan-id" -> {
        Table table = catalog.load(root);
        var scan = table
          .newScan()
          .filter(Expressions.equal("id", Long.parseLong(args[2])));
        try (CloseableIterable<FileScanTask> tasks = scan.planFiles()) {
          for (FileScanTask task : tasks) {
            System.out.println(task.file().location());
          }
        }
      }
      case "scan-transform" -> {
        var table = catalog.load(root);
        var predicate =
          args.length > 2
            ? ExpressionParser.fromJson(args[2], table.schema())
            : Expressions.or(
                Expressions.equal(Expressions.<Integer>bucket("id", 97), 25),
                Expressions.lessThan(
                  Expressions.<CharSequence>truncate("message", 2),
                  "m"
                )
              );
        System.out.println(ExpressionParser.toJson(predicate));
        try (
          var rows = IcebergGenerics.read(table)
            .where(predicate)
            .select("id")
            .build()
        ) {
          for (var row : rows) System.out.println(row.getField("id"));
        }
      }
      case "check-data-locations" -> {
        var table = catalog.load(root);
        var provider = LocationProviders.locationsFor(
          table.location(),
          table.properties()
        );
        try (var tasks = table.newScan().planFiles()) {
          for (var task : tasks) {
            String actual = task.file().location();
            var name = java.util.regex.Pattern.compile(
              "[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}\\.[a-z]+$"
            ).matcher(actual);
            if (!name.find()) throw new IllegalArgumentException(actual);
            String expected = task.spec().isUnpartitioned()
              ? provider.newDataLocation(name.group())
              : provider.newDataLocation(
                  task.spec(),
                  task.file().partition(),
                  name.group()
                );
            System.out.println(actual + "\t" + expected);
          }
        }
      }
      case "format-partition-values" -> {
        var floats = Transforms.<Float>identity(Types.FloatType.get());
        var doubles = Transforms.<Double>identity(Types.DoubleType.get());
        for (String bits : java.nio.file.Files.readAllLines(path)) {
          if (bits.startsWith("f")) {
            float value = Float.intBitsToFloat(
              Integer.parseUnsignedInt(bits.substring(1), 16)
            );
            System.out.println(
              floats.toHumanString(Types.FloatType.get(), value)
            );
          } else {
            double value = Double.longBitsToDouble(
              Long.parseUnsignedLong(bits.substring(1), 16)
            );
            System.out.println(
              doubles.toHumanString(Types.DoubleType.get(), value)
            );
          }
        }
      }
      case "append-partition-paths" -> {
        var table = catalog.load(root);
        var format = FileFormat.valueOf(
          args[2].toUpperCase(java.util.Locale.ROOT)
        );
        var factory = new GenericFileWriterFactory.Builder(table)
          .dataFileFormat(format)
          .build();
        var provider = LocationProviders.locationsFor(
          table.location(), table.properties()
        );
        var append = table.newFastAppend();
        long id = 100;
        for (int i = 3; i < args.length; i++) {
          var row = GenericRecord.create(table.schema());
          row.setField("id", id++);
          Object value = switch (args[i].charAt(0)) {
            case 'N' -> null;
            case 'F' -> Float.valueOf(args[i].substring(1));
            case 'D' -> Double.valueOf(args[i].substring(1));
            default -> args[i].substring(1);
          };
          row.setField("message", value);
          var partition = new PartitionKey(table.spec(), table.schema());
          partition.partition(row);
          var location = provider.newDataLocation(
            table.spec(), partition,
            UUID.randomUUID() + "." +
            format.name().toLowerCase(java.util.Locale.ROOT)
          );
          var writer = factory.newDataWriter(
            EncryptedFiles.plainAsEncryptedOutput(
              table.io().newOutputFile(location)
            ),
            table.spec(), partition
          );
          try (writer) {
            writer.write(row);
          }
          append.appendFile(writer.toDataFile());
        }
        append.commit();
      }
      case "append-with-location-provider" -> {
        var table = catalog.load(root);
        var row = GenericRecord.create(table.schema());
        row.setField("id", Long.parseLong(args[2]));
        row.setField("message", args[3]);
        var partition = new PartitionKey(table.spec(), table.schema());
        partition.partition(row);
        var factory = new GenericFileWriterFactory.Builder(table)
          .dataFileFormat(FileFormat.AVRO)
          .build();
        var provider = LocationProviders.locationsFor(
          table.location(),
          table.properties()
        );
        var location = provider.newDataLocation(
          table.spec(),
          partition,
          UUID.randomUUID() + ".avro"
        );
        var writer = factory.newDataWriter(
          EncryptedFiles.plainAsEncryptedOutput(
            table.io().newOutputFile(location)
          ),
          table.spec(),
          partition
        );
        try (writer) {
          writer.write(row);
        }
        table.newFastAppend().appendFile(writer.toDataFile()).commit();
      }
      case "scan-appends" -> {
        var table = catalog.load(root);
        long from = Long.parseLong(args[2]);
        long to = Long.parseLong(args[3]);
        long lower = Long.parseLong(args[4]);
        var scan = table
          .newIncrementalAppendScan()
          .fromSnapshotExclusive(from)
          .toSnapshot(to)
          .filter(Expressions.greaterThanOrEqual("id", lower))
          .select("id");
        try (var tasks = scan.planFiles()) {
          for (var task : tasks) {
            System.out.println("file\t" + task.file().location());
            var builder = FormatModelRegistry.readBuilder(
              task.file().format(),
              Record.class,
              table.io().newInputFile(task.file())
            );
            try (var rows = builder.project(scan.schema()).build()) {
              for (var row : rows) {
                long id = (Long) row.getField("id");
                if (id >= lower) System.out.println("row\t" + id);
              }
            }
          }
        }
      }
      case "scan-changes" -> {
        var table = catalog.load(root);
        var scan = table
          .newIncrementalChangelogScan()
          .fromSnapshotExclusive(Long.parseLong(args[2]))
          .toSnapshot(Long.parseLong(args[3]))
          .select("id", "message");
        try (var tasks = scan.planFiles()) {
          for (var task : tasks) {
            var file =
              task instanceof org.apache.iceberg.AddedRowsScanTask added
                ? added.file()
                : ((org.apache.iceberg.DeletedDataFileScanTask) task).file();
            var builder = FormatModelRegistry.readBuilder(
              file.format(),
              Record.class,
              table.io().newInputFile(file)
            );
            try (var rows = builder.project(scan.schema()).build()) {
              for (var row : rows) {
                System.out.println(
                  task.operation() +
                    "\t" +
                    task.commitSnapshotId() +
                    "\t" +
                    task.changeOrdinal() +
                    "\t" +
                    row.getField("id") +
                    "\t" +
                    row.getField("message")
                );
              }
            }
          }
        }
      }
      case "delete-orc" -> delete(
        catalog.load(root),
        path,
        FileFormat.ORC,
        FileFormat.ORC
      );
      case "delete" -> delete(
        catalog.load(root),
        path,
        FileFormat.PARQUET,
        FileFormat.PARQUET
      );
      case "expire" -> {
        Table table = catalog.load(root);
        var expiration = table
          .expireSnapshots()
          .expireOlderThan(Long.parseLong(args[2]))
          .retainLast(1);
        switch (args.length > 3 ? args[3] : "") {
          case "clean-metadata" -> expiration
            .cleanExpiredFiles(false)
            .cleanExpiredMetadata(true);
          case "metadata-only" -> expiration.cleanupLevel(
            org.apache.iceberg.ExpireSnapshots.CleanupLevel.METADATA_ONLY
          );
          case "all" -> expiration.cleanupLevel(
            org.apache.iceberg.ExpireSnapshots.CleanupLevel.ALL
          );
          default -> expiration.cleanExpiredFiles(false);
        }
        expiration.commit();
        for (var snapshot : table.snapshots()) {
          System.out.println(snapshot.snapshotId());
        }
      }
      case "append" -> append(
        catalog.load(root),
        path,
        FileFormat.AVRO,
        321L,
        "mixed"
      );
      case "write-unassigned-v1-manifest" -> {
        var table = catalog.load(root);
        var file = writeRowFile(table, path, FileFormat.AVRO, 41L, "external");
        try (var writer = ManifestFiles.write(
          1, table.spec(), table.io().newOutputFile(args[2]), null
        )) {
          writer.add(file);
        }
      }
      case "append-to-branch" -> {
        var table = catalog.load(root);
        table
          .newFastAppend()
          .toBranch(args[2])
          .appendFile(writeRowFile(table, path, FileFormat.AVRO, 321L, "mixed"))
          .commit();
      }
      case "append-merging" -> {
        var table = catalog.load(root);
        for (long id = 1; id <= 3; id++) {
          table
            .newAppend()
            .appendFile(
              writeRowFile(table, path, FileFormat.AVRO, id, "row " + id)
            )
            .commit();
        }
      }
      case "append-avro-blocks" -> {
        var table = catalog.load(root);
        var rows = new ArrayList<Record>(6_000);
        var padding = "x".repeat(128);
        for (long id = 0; id < 6_000; id++) {
          var row = GenericRecord.create(table.schema());
          row.setField("id", id);
          row.setField("message", padding + id);
          rows.add(row);
        }
        table
          .newAppend()
          .appendFile(writeRecords(table, path, FileFormat.AVRO, rows))
          .commit();
      }
      case "write-external-files" -> {
        var table = catalog.load(root);
        var formats = List.of(
          FileFormat.AVRO,
          FileFormat.PARQUET,
          FileFormat.ORC
        );
        for (int i = 0; i < formats.size(); i++) {
          var file = writeRowFile(
            table,
            path,
            formats.get(i),
            i + 1L,
            "external"
          );
          var size =
            file.columnSizes() == null ? null : file.columnSizes().get(1);
          var lower =
            file.lowerBounds() == null ? null : file.lowerBounds().get(1);
          System.out.println(
            file.format() +
              "\t" +
              file.location() +
              "\t" +
              size +
              "\t" +
              (lower == null
                ? "null"
                : HexFormat.of().formatHex(ByteBuffers.toByteArray(lower))) +
              "\t" +
              file.splitOffsets()
          );
        }
      }
      case "rewrite-manifests" -> catalog
        .load(root)
        .rewriteManifests()
        .clusterBy(file -> 0)
        .commit();
      case "fast-forward" -> catalog
        .load(root)
        .manageSnapshots()
        .fastForwardBranch(args[2], args[3])
        .commit();
      case "cherry-pick" -> catalog
        .load(root)
        .manageSnapshots()
        .cherrypick(Long.parseLong(args[2]))
        .commit();
      case "transaction" -> {
        var table = catalog.load(root);
        var txn = table.newTransaction();
        txn.updateSchema().addColumn("audit", Types.StringType.get()).commit();
        var row = GenericRecord.create(txn.table().schema());
        row.setField("id", 3L);
        row.setField("message", "java");
        row.setField("region", "south");
        row.setField("audit", "java transaction");
        txn
          .newFastAppend()
          .appendFile(writeRecordFile(txn.table(), path, FileFormat.AVRO, row))
          .commit();
        txn.updateProperties().set("owner", "java").commit();
        txn.commitTransaction();
      }
      case "inspect-transaction" -> {
        var table = catalog.load(root);
        var rows = new TreeMap<Long, String>();
        try (var records = IcebergGenerics.read(table).build()) {
          for (var row : records) {
            rows.put(
              (Long) row.getField("id"),
              row.getField("message") + "\t" + row.getField("region")
            );
          }
        }
        System.out.println(table.properties().get("owner"));
        rows.forEach((id, value) -> System.out.println(id + "\t" + value));
      }
      case "stage-overwrite" -> {
        var table = catalog.load(root);
        var file = writeRowFile(
          table,
          path,
          FileFormat.AVRO,
          Long.parseLong(args[2]),
          args[3]
        );
        table
          .newReplacePartitions()
          .addFile(file)
          .set("wap.id", args[4])
          .stageOnly()
          .commit();
      }
      case "audit-append" -> {
        var table = catalog.load(root);
        table
          .manageSnapshots()
          .createBranch(args[2], table.currentSnapshot().snapshotId())
          .commit();
        var file = writeRowFile(
          table,
          path,
          FileFormat.AVRO,
          Long.parseLong(args[3]),
          "java audit"
        );
        table.newFastAppend().appendFile(file).toBranch(args[2]).commit();
      }
      case "replace-partition" -> {
        var table = catalog.load(root);
        var file = writeRowFile(
          table,
          path,
          FileFormat.AVRO,
          Long.parseLong(args[2]),
          args[3]
        );
        table.newReplacePartitions().addFile(file).commit();
      }
      case "inspect-promoted-struct" -> {
        try (var rows = IcebergGenerics.read(catalog.load(root)).build()) {
          for (var row : rows) {
            Record detail = (Record) row.getField("detail");
            System.out.println(
              row.getField("id") + "\t" +
              (detail == null ? null : detail.getField("quantity"))
            );
          }
        }
      }
      case "inspect-evolved" -> {
        Table table = catalog.load(root);
        List<Record> rows = new ArrayList<>();
        try (
          CloseableIterable<Record> records = IcebergGenerics.read(
            table
          ).build()
        ) {
          records.forEach(rows::add);
        }
        rows.sort(Comparator.comparingLong(row -> (long) row.getField("id")));
        for (Record row : rows) {
          System.out.println(
            row.getField("id") +
              "\t" +
              row.getField("label") +
              "\t" +
              row.getField("amount") +
              "\t" +
              row.getField("generation") +
              "\t" +
              row.getField("weight") +
              "\t" +
              row.getField("optional_null")
          );
        }
      }
      case "inspect-metadata-table" -> {
        var type = MetadataTableType.from(args[2]);
        var columns = Arrays.copyOfRange(args, 3, args.length);
        var scan = MetadataTableUtils.createMetadataTableInstance(
          catalog.load(root),
          type
        )
          .newScan()
          .select(columns);
        var indexes = Arrays.stream(columns)
          .mapToInt(name ->
            scan.schema().columns().indexOf(scan.schema().findField(name))
          )
          .toArray();
        try (var tasks = scan.planFiles()) {
          for (var task : tasks) {
            try (var rows = task.asDataTask().rows()) {
              for (var row : rows) {
                var cells = new ArrayList<String>();
                for (int index : indexes)
                  cells.add(String.valueOf(row.get(index, Object.class)));
                System.out.println(String.join("\t", cells));
              }
            }
          }
        }
      }
      case "inspect-lineage" -> {
        var table = catalog.load(root);
        var schema = MetadataColumns.schemaWithRowLineage(table.schema());
        var rows = new TreeMap<Long, String>();
        try (
          var records = IcebergGenerics.read(table).project(schema).build()
        ) {
          for (var row : records) {
            rows.put(
              (Long) row.getField("id"),
              row.getField("_row_id") +
                "\t" +
                row.getField("_last_updated_sequence_number")
            );
          }
        }
        rows.forEach((id, value) -> System.out.println(id + "\t" + value));
      }
      case "inspect-signed-zero" -> {
        var table = catalog.load(root);
        var rows = new TreeMap<Long, String>();
        try (var records = IcebergGenerics.read(table).build()) {
          for (var row : records) {
            var details = (Record) row.getField("details");
            var reading = Float.floatToRawIntBits(
              (float) row.getField("reading")
            );
            var score = Double.doubleToRawLongBits(
              (double) details.getField("score")
            );
            rows.put(
              (long) row.getField("id"),
              Integer.toHexString(reading) + "\t" + Long.toHexString(score)
            );
          }
        }
        rows.forEach((id, value) -> System.out.println(id + "\t" + value));
      }
      case "plan-compaction-groups" -> {
        var planner = new BinPackRewriteFilePlanner(catalog.load(root));
        planner.init(
          Map.of(
            "rewrite-all",
            "true",
            "max-file-group-input-files",
            args[2],
            "max-files-to-rewrite",
            args[3],
            "rewrite-job-order",
            args[4]
          )
        );
        try (var groups = planner.plan().groups()) {
          groups.forEach(group -> System.out.println(group.inputFileNum()));
        }
      }
      case "inspect", "inspect-encrypted" -> {
        Table loaded = catalog.load(root);
        boolean encrypted = args[0].equals("inspect-encrypted");
        Table table = encrypted ? withEncryption(loaded) : loaded;
        System.out.println(
          ((BaseTable) table).operations().current().formatVersion()
        );
        System.out.println(table.currentSnapshot().snapshotId());
        List<Record> rows = encrypted
          ? encryptedRows(table)
          : new ArrayList<>();
        if (!encrypted) {
          try (
            CloseableIterable<Record> records = IcebergGenerics.read(
              table
            ).build()
          ) {
            records.forEach(rows::add);
          }
        }
        rows.sort(Comparator.comparingLong(row -> (long) row.getField("id")));
        var selected = new HashSet<Long>();
        for (int i = 2; i < args.length; i++) selected.add(
          Long.parseLong(args[i])
        );
        for (Record row : rows) {
          if (
            !selected.isEmpty() && !selected.contains(row.getField("id"))
          ) continue;
          System.out.println(
            row.getField("id") + "\t" + row.getField("message")
          );
        }
      }
      default -> throw new IllegalArgumentException(args[0]);
    }
  }

  private static List<Record> encryptedRows(Table table) throws Exception {
    List<Record> rows = new ArrayList<>();
    try (var tasks = table.newScan().planFiles()) {
      for (FileScanTask task : tasks) {
        Map<String, DeleteFile> files = new LinkedHashMap<>();
        task.deletes().forEach(file -> files.put(file.location(), file));
        var filter = new GenericDeleteFilter(
          table.io(),
          task,
          table.schema(),
          table.schema()
        ) {
          @Override
          protected InputFile getInputFile(String location) {
            // A path alone loses the key metadata held by the delete
            // descriptor.
            return table.io().newInputFile(files.get(location));
          }
        };
        var data = FormatModelRegistry.readBuilder(
          task.file().format(),
          Record.class,
          table.io().newInputFile(task.file())
        )
          .project(filter.requiredSchema())
          .build();
        try (var visible = filter.filter(data)) {
          visible.forEach(rows::add);
        }
      }
    }
    return rows;
  }

  private static Table withEncryption(Table base) {
    var ops = ((BaseTable) base).operations();
    var kms = new KeyManagementClient() {
      private final byte[] fixtureKey = new byte[16];

      @Override
      public void initialize(Map<String, String> properties) {}

      @Override
      public ByteBuffer wrapKey(ByteBuffer key, String wrappingKeyId) {
        return ByteBuffer.wrap(
          new Ciphers.AesGcmEncryptor(fixtureKey).encrypt(bytes(key), null)
        );
      }

      @Override
      public ByteBuffer unwrapKey(ByteBuffer wrapped, String wrappingKeyId) {
        return ByteBuffer.wrap(
          new Ciphers.AesGcmDecryptor(fixtureKey).decrypt(bytes(wrapped), null)
        );
      }

      private byte[] bytes(ByteBuffer input) {
        var value = new byte[input.remaining()];
        input.duplicate().get(value);
        return value;
      }
    };
    var encryption = new StandardEncryptionManager(
      ops.current().encryptionKeys(),
      FIXTURE_MASTER_ID,
      32,
      kms
    );
    var io = EncryptingFileIO.combine(ops.io(), encryption);
    return new BaseTable(
      new TableOperations() {
        @Override
        public TableMetadata current() {
          return ops.current();
        }

        @Override
        public TableMetadata refresh() {
          return ops.refresh();
        }

        @Override
        public void commit(TableMetadata baseMetadata, TableMetadata next) {
          ops.commit(baseMetadata, next);
        }

        @Override
        public FileIO io() {
          return io;
        }

        @Override
        public EncryptionManager encryption() {
          return encryption;
        }

        @Override
        public String metadataFileLocation(String fileName) {
          return ops.metadataFileLocation(fileName);
        }

        @Override
        public LocationProvider locationProvider() {
          return ops.locationProvider();
        }
      },
      base.name()
    );
  }

  private static void writeEncryptedAvro(
    Table table,
    Path path
  ) throws Exception {
    var data = path.resolve("data").resolve("encrypted.avro");
    java.nio.file.Files.createDirectories(data.getParent());
    var factory = new GenericFileWriterFactory.Builder(table)
      .dataFileFormat(FileFormat.AVRO)
      .build();
    var writer = factory.newDataWriter(
      table.encryption().encrypt(Files.localOutput(data.toFile())),
      table.spec(),
      null
    );
    try (writer) {
      var row = GenericRecord.create(table.schema());
      row.setField("id", 1L);
      row.setField("message", "a".repeat(1_100_000));
      writer.write(row);
      row.setField("id", 2L);
      row.setField("message", "kept");
      writer.write(row);
    }
    table.newFastAppend().appendFile(writer.toDataFile()).commit();
  }

  private static void writeEncryptedParquet(
    Table table,
    Path path
  ) throws Exception {
    var data = path.resolve("data").resolve("encrypted.parquet");
    java.nio.file.Files.createDirectories(data.getParent());
    var factory = new GenericFileWriterFactory.Builder(table)
      .dataFileFormat(FileFormat.PARQUET)
      .build();
    var writer = factory.newDataWriter(
      table.encryption().encrypt(Files.localOutput(data.toFile())),
      table.spec(),
      null
    );
    var random = new Random(7);
    try (writer) {
      for (int i = 0; i < 360; i++) {
        var row = GenericRecord.create(table.schema());
        var bytes = new byte[2048];
        random.nextBytes(bytes);
        row.setField("id", (long) i);
        row.setField("message", i % 7 == 0 ? null : "group-" + (i % 4));
        row.setField("payload", ByteBuffer.wrap(bytes));
        row.setField(
          "numbers",
          i % 3 == 0
            ? null
            : i % 3 == 1
              ? List.of()
              : Arrays.asList((long) i, null, 2L)
        );
        writer.write(row);
      }
    }
    table.newFastAppend().appendFile(writer.toDataFile()).commit();
  }

  private static void writeParquetColumnSettings(
    HadoopTables catalog,
    Path path,
    String root,
    String mode,
    boolean pad,
    boolean checksums
  ) throws Exception {
    var details = Types.StructType.of(
      Types.NestedField.optional(3, "left", Types.StringType.get()),
      Types.NestedField.optional(4, "right", Types.StringType.get())
    );
    var fields = new ArrayList<>(
      List.of(
        Types.NestedField.required(1, "id", Types.LongType.get()),
        Types.NestedField.optional(2, "details", details)
      )
    );
    if (pad) fields.add(
      Types.NestedField.required(5, "padding", Types.BinaryType.get())
    );
    var schema = new Schema(fields);
    boolean mixed = mode.equals("mixed");
    var properties = new LinkedHashMap<>(
      Map.of(
        "format-version",
        "3",
        "write.metadata.metrics.default",
        "full",
        "write.parquet.stats-enabled.column.details.left",
        "false",
        "write.parquet.dict-encoding-enabled.column.details.left",
        "false",
        "write.parquet.page-version",
        mixed ? "v2" : mode
      )
    );
    if (checksums) {
      properties.put("write.parquet.compression-codec", "uncompressed");
      properties.put(
        "write.parquet.dict-encoding-enabled.column.padding",
        "false"
      );
      properties.put("write.parquet.page-row-limit", "16");
    }
    if (mixed) {
      properties.put("write.parquet.dict-size-bytes", "128");
      properties.put("write.parquet.page-size-bytes", "1024");
    }
    var table = catalog.create(
      schema,
      PartitionSpec.unpartitioned(),
      properties,
      root
    );
    var destination = path.resolve("data").resolve("settings.parquet");
    java.nio.file.Files.createDirectories(destination.getParent());
    var factory = new GenericFileWriterFactory.Builder(table)
      .dataFileFormat(FileFormat.PARQUET)
      .build();
    var writer = factory.newDataWriter(
      table.encryption().encrypt(Files.localOutput(destination.toFile())),
      table.spec(),
      null
    );
    var random = new Random(719L);
    try (writer) {
      for (long i = 0; i < (mixed ? 768 : 256); i++) {
        var row = GenericRecord.create(table.schema());
        var nested = GenericRecord.create(details);
        row.setField("id", i);
        row.setField("details", nested);
        nested.setField("left", "left value repeated " + (i % 2));
        nested.setField(
          "right",
          mixed && i >= 512
            ? "tail-" + i + "-" + "x".repeat(64)
            : "right value repeated " + (i % 2)
        );
        if (pad) {
          byte[] padding = new byte[32];
          random.nextBytes(padding);
          row.setField("padding", ByteBuffer.wrap(padding));
        }
        writer.write(row);
      }
    }
    table.newFastAppend().appendFile(writer.toDataFile()).commit();
  }

  private static void readParquetColumnSettings(Table raw) throws Exception {
    var table = raw.properties().containsKey("encryption.key-id")
      ? withEncryption(raw)
      : raw;
    try (var rows = IcebergGenerics.read(table).build()) {
      for (Record row : rows) {
        var details = (Record) row.getField("details");
        System.out.printf(
          "%s\t%s\t%s%n",
          row.getField("id"),
          details.getField("left"),
          details.getField("right")
        );
      }
    }
  }

  private static void verifyParquetBlooms(Table raw) throws Exception {
    var table = raw.properties().containsKey("encryption.key-id")
      ? withEncryption(raw)
      : raw;
    try (var tasks = table.newScan().planFiles()) {
      for (var task : tasks) {
        var data = task.file();
        var input = new LocalInputFile(
          Path.of(java.net.URI.create(data.location()))
        );
        try (
          var reader = ParquetFileReader.open(
            input,
            parquetReadOptions(table, data)
          )
        ) {
          var schema = reader.getFileMetaData().getSchema();
          var columnIO = new ColumnIOFactory().getColumnIO(schema);
          int ordinal = 0;
          for (var group : reader.getFooter().getBlocks()) {
            var filters = new ArrayList<BloomFilter>();
            var columns = group.getColumns();
            for (var column : columns) {
              var filter = reader.readBloomFilter(column);
              filters.add(filter);
              if (filter != null) {
                System.out.printf(
                  "%d\t%s\t%d%n",
                  ordinal,
                  column.getPath().toDotString(),
                  filter.getBitsetSize()
                );
              }
            }
            try (var pages = reader.readNextRowGroup()) {
              var records = columnIO.getRecordReader(
                pages,
                new GroupRecordConverter(schema)
              );
              for (long row = 0; row < pages.getRowCount(); row++) {
                var record = records.read();
                for (int c = 0; c < columns.size(); c++) {
                  var filter = filters.get(c);
                  if (filter != null) {
                    var column = columns.get(c);
                    checkBloomValues(
                      record,
                      column.getPath().toArray(),
                      0,
                      column.getPrimitiveType().getPrimitiveTypeName(),
                      filter
                    );
                  }
                }
              }
            }
            ordinal++;
          }
        }
      }
    }
  }

  private static ParquetReadOptions parquetReadOptions(
    Table table,
    DataFile data
  ) {
    var options = ParquetReadOptions.builder();
    if (data.keyMetadata() != null) {
      var encrypted = (NativeEncryptionInputFile) table.io().newInputFile(data);
      var key = encrypted.keyMetadata();
      options.withDecryption(
        FileDecryptionProperties.builder()
          .withFooterKey(ByteBuffers.toByteArray(key.encryptionKey()))
          .withAADPrefix(ByteBuffers.toByteArray(key.aadPrefix()))
          .build()
      );
    }
    return options.build();
  }

  private static void writeEncryptedPageIndex(
    HadoopTables catalog,
    Path path,
    String root,
    String version,
    String cipher
  ) throws Exception {
    var schema = new Schema(
      SCHEMA.columns().get(0),
      Types.NestedField.optional(2, "score", Types.IntegerType.get()),
      Types.NestedField.required(3, "payload", Types.BinaryType.get())
    );
    var table = withEncryption(
      catalog.create(
        schema,
        PartitionSpec.unpartitioned(),
        Map.of(
          "format-version",
          "3",
          "encryption.key-id",
          FIXTURE_MASTER_ID,
          "write.metadata.metrics.default",
          "counts"
        ),
        root
      )
    );
    var data = path.resolve("data").resolve("encrypted-indexed.parquet");
    java.nio.file.Files.createDirectories(data.getParent());
    var output = (NativeEncryptionOutputFile) table
      .encryption()
      .encrypt(Files.localOutput(data.toFile()));
    var key = output.keyMetadata();
    var type = ParquetSchemaUtil.convert(schema, "table");
    var groups = new SimpleGroupFactory(type);
    var writer = ExampleParquetWriter.builder(new LocalOutputFile(data))
      .withType(type)
      .withWriterVersion(
        version.equals("v1")
          ? WriterVersion.PARQUET_1_0
          : WriterVersion.PARQUET_2_0
      )
      .withPageSize(17000)
      .withPageRowCountLimit(16)
      .withRowGroupSize(4_000_000L)
      .withMinRowCountForPageSizeCheck(1)
      .withMaxRowCountForPageSizeCheck(8)
      .withDictionaryEncoding(false)
      .withEncryption(
        FileEncryptionProperties.builder(
          ByteBuffers.toByteArray(key.encryptionKey())
        )
          .withAADPrefix(ByteBuffers.toByteArray(key.aadPrefix()))
          .withoutAADPrefixStorage()
          .withAlgorithm(ParquetCipher.valueOf(cipher))
          .build()
      )
      .build();
    try (writer) {
      for (int i = 0; i < 256; i++) {
        var row = groups
          .newGroup()
          .append("id", (long) i)
          .append(
            "payload",
            Binary.fromConstantByteArray(
              ByteBuffer.allocate(4096).putInt(0, i).array()
            )
          );
        if (i < 16 || i >= 32) row.append("score", i);
        writer.write(row);
      }
    }
    table
      .newAppend()
      .appendFile(
        DataFiles.builder(table.spec())
          .withInputFile(Files.localInput(data.toFile()))
          .withFormat(FileFormat.PARQUET)
          .withRecordCount(256)
          .withEncryptionKeyMetadata(key)
          .build()
      )
      .commit();
  }

  private static void checkBloomValues(
    Group group,
    String[] path,
    int depth,
    PrimitiveTypeName physical,
    BloomFilter filter
  ) {
    var field = path[depth];
    for (int i = 0; i < group.getFieldRepetitionCount(field); i++) {
      if (depth < path.length - 1) {
        checkBloomValues(
          group.getGroup(field, i),
          path,
          depth + 1,
          physical,
          filter
        );
        continue;
      }
      long hash = switch (physical) {
        case INT32 -> filter.hash(group.getInteger(field, i));
        case INT64 -> filter.hash(group.getLong(field, i));
        case FLOAT -> filter.hash(group.getFloat(field, i));
        case DOUBLE -> filter.hash(group.getDouble(field, i));
        case BINARY, FIXED_LEN_BYTE_ARRAY -> filter.hash(
          group.getBinary(field, i)
        );
        case BOOLEAN -> filter.hash(
          Binary.fromConstantByteArray(new byte[] {
            (byte) (group.getBoolean(field, i) ? 1 : 0),
          })
        );
        default -> throw new IllegalArgumentException(
          "Unexpected Bloom column type " + physical
        );
      };
      if (!filter.findHash(hash)) throw new IllegalStateException(
        "Bloom index missed " + String.join(".", path)
      );
    }
  }

  private static void writeBloomParquet(
    HadoopTables catalog,
    Path path,
    String root,
    String cipher
  ) throws Exception {
    var schema = new Schema(
      Types.NestedField.required(1, "id", Types.LongType.get()),
      Types.NestedField.required(2, "payload", Types.StringType.get()),
      Types.NestedField.optional(
        3,
        "details",
        Types.StructType.of(
          Types.NestedField.required(4, "code", Types.IntegerType.get()),
          Types.NestedField.required(5, "tag", Types.StringType.get())
        )
      ),
      Types.NestedField.required(6, "amount", Types.DecimalType.of(20, 4)),
      Types.NestedField.required(7, "instant", Types.TimestampType.withZone()),
      Types.NestedField.required(8, "score", Types.DoubleType.get())
    );
    var properties = cipher.equals("PLAIN")
      ? Map.of("format-version", "3")
      : Map.of("format-version", "3", "encryption.key-id", FIXTURE_MASTER_ID);
    var table = catalog.create(
      schema,
      PartitionSpec.unpartitioned(),
      properties,
      root
    );
    var data = path.resolve("data").resolve("indexed.parquet");
    java.nio.file.Files.createDirectories(data.getParent());
    var type = ParquetSchemaUtil.convert(table.schema(), "table");
    var groups = new SimpleGroupFactory(type);
    var builder = ExampleParquetWriter.builder(new LocalOutputFile(data))
      .withType(type)
      .withPageRowCountLimit(256)
      .withRowGroupSize(420_000L)
      .withDictionaryEncoding(false);
    for (var column : List.of(
      "id",
      "details.code",
      "details.tag",
      "amount",
      "instant",
      "score"
    )) {
      builder
        .withBloomFilterEnabled(column, true)
        .withBloomFilterNDV(column, 1024)
        .withBloomFilterFPP(column, 0.000001);
    }
    NativeEncryptionOutputFile encrypted = null;
    if (!cipher.equals("PLAIN")) {
      table = withEncryption(table);
      encrypted = (NativeEncryptionOutputFile) table
        .encryption()
        .encrypt(Files.localOutput(data.toFile()));
      var key = encrypted.keyMetadata();
      builder.withEncryption(
        FileEncryptionProperties.builder(
          ByteBuffers.toByteArray(key.encryptionKey())
        )
          .withAADPrefix(ByteBuffers.toByteArray(key.aadPrefix()))
          .withoutAADPrefixStorage()
          .withAlgorithm(ParquetCipher.valueOf(cipher))
          .build()
      );
    }
    var writer = builder.build();
    int amountWidth = type.getType("amount").asPrimitiveType().getTypeLength();
    int count = 5120;
    var random = new Random(111);
    try (writer) {
      for (int i = 0; i < count; i++) {
        byte[] payload = new byte[320];
        random.nextBytes(payload);
        long unscaled = i * 10_000L + (i % 2 != 0 ? 0 : 1234);
        byte[] decimal = new byte[amountWidth];
        ByteBuffer.wrap(decimal, amountWidth - Long.BYTES, Long.BYTES).putLong(
          unscaled
        );
        var row = groups
          .newGroup()
          .append("id", 2L * i)
          .append("payload", HexFormat.of().formatHex(payload))
          .append("amount", Binary.fromConstantByteArray(decimal))
          .append("instant", i * 1_000_000L + 1234)
          .append("score", i == 2255 ? -0.0 : i == 2256 ? 0.0 : i + 0.25);
        if (i % 13 != 0) row
          .addGroup("details")
          .append("code", 2 * i)
          .append("tag", "猫の長いラベルを使う行グループ-" + (i % 7));
        writer.write(row);
      }
    }
    var descriptor = DataFiles.builder(table.spec())
      .withInputFile(Files.localInput(data.toFile()))
      .withFormat(FileFormat.PARQUET)
      .withRecordCount(count);
    if (encrypted != null) descriptor.withEncryptionKeyMetadata(
      encrypted.keyMetadata()
    );
    table.newFastAppend().appendFile(descriptor.build()).commit();
    var blocks = writer.getFooter().getBlocks();
    long candidates = 0;
    for (var block : blocks) {
      var id = block.getColumns().get(0);
      if (id.getBloomFilterLength() <= 0) throw new IllegalStateException(
        "Missing id Bloom index"
      );
      if (
        (Long) id.getStatistics().genericGetMin() <= 4511L &&
        (Long) id.getStatistics().genericGetMax() >= 4511L
      ) {
        candidates += block.getRowCount();
      }
    }
    if (candidates == 0 || blocks.size() < 2) throw new IllegalStateException(
      "Unexpected Parquet candidate groups"
    );
  }

  private static void writeCtrParquet(
    Table table,
    Path path,
    WriterVersion version
  ) throws Exception {
    Path data = path.resolve("data").resolve("ctr.parquet");
    java.nio.file.Files.createDirectories(data.getParent());
    var output = (NativeEncryptionOutputFile) table
      .encryption()
      .encrypt(Files.localOutput(data.toFile()));
    var key = output.keyMetadata();
    var encryption = FileEncryptionProperties.builder(
      ByteBuffers.toByteArray(key.encryptionKey())
    )
      .withAADPrefix(ByteBuffers.toByteArray(key.aadPrefix()))
      .withoutAADPrefixStorage()
      .withAlgorithm(ParquetCipher.AES_GCM_CTR_V1)
      .build();
    var schema = ParquetSchemaUtil.convert(table.schema(), "table");
    var groups = new SimpleGroupFactory(schema);
    var writer = ExampleParquetWriter.builder(new LocalOutputFile(data))
      .withType(schema)
      .withEncryption(encryption)
      .withWriterVersion(version)
      .withPageRowCountLimit(32)
      .withMinRowCountForPageSizeCheck(16)
      .withRowGroupSize(65536L)
      .withPageWriteChecksumEnabled(true)
      .enableValidation()
      .build();
    var random = new Random(7);
    try (writer) {
      for (int i = 0; i < 360; i++) {
        var payload = new byte[2048];
        random.nextBytes(payload);
        var row = groups
          .newGroup()
          .append("id", (long) i)
          .append("payload", Binary.fromConstantByteArray(payload));
        if (i % 7 != 0) row.append("message", "group-" + (i % 4));
        if (i % 3 != 0) {
          var numbers = row.addGroup("numbers");
          if (i % 3 == 2) {
            numbers.addGroup("list").append("element", (long) i);
            numbers.addGroup("list");
            numbers.addGroup("list").append("element", 2L);
          }
        }
        writer.write(row);
      }
    }
    var offsets = writer
      .getFooter()
      .getBlocks()
      .stream()
      .map(BlockMetaData::getStartingPos)
      .sorted()
      .toList();
    var file = DataFiles.builder(table.spec())
      .withInputFile(output.plainOutputFile().toInputFile())
      .withEncryptionKeyMetadata(key)
      .withFormat(FileFormat.PARQUET)
      .withRecordCount(360L)
      .withSplitOffsets(offsets)
      .build();
    table.newFastAppend().appendFile(file).commit();
  }

  private static void writeVariants(Table table, Path path) throws Exception {
    var type = MessageTypeParser.parseMessageType(
      """
      message variant_schema {
        optional group typed_value {
          required group count { optional binary value; optional int64 \
      typed_value; }
          required group occurred { optional binary value; optional int64 \
      typed_value (TIMESTAMP(NANOS,true)); }
          required group amount { optional binary value; optional \
      fixed_len_byte_array(16) typed_value (DECIMAL(38,2)); }
          required group a.b { optional binary value; optional int32 \
      typed_value; }
          required group __proto__ { optional binary value; optional binary \
      typed_value (STRING); }
          required group events {
            optional binary value;
            optional group typed_value (LIST) {
              repeated group list {
                required group element { optional binary value; optional binary\
       typed_value (STRING); }
              }
            }
          }
        }
      }
      """
    ).getType("typed_value");
    var metadata = Variants.metadata(
      "other",
      "count",
      "events",
      "occurred",
      "amount",
      "a.b",
      "__proto__"
    );
    var object = Variants.object(metadata);
    var items = Variants.array();
    items.add(Variants.of("opened"));
    items.add(Variants.ofNull());
    items.add(Variants.of(true));
    object.put("events", items);
    object.put("other", Variants.of("unshredded"));
    object.put("count", Variants.of(Long.MAX_VALUE));
    object.put(
      "occurred",
      Variants.ofTimestamptzNanos(-9_007_199_254_740_993L)
    );
    object.put(
      "amount",
      Variants.of(new BigDecimal("-123456789012345678901234567890123456.78"))
    );
    object.put("a.b", Variants.of(-31));
    object.put("__proto__", Variants.of("literal field"));
    var explicitNull = Variants.object(metadata);
    explicitNull.put("count", Variants.ofNull());
    var emptyArray = Variants.object(metadata);
    emptyArray.put("events", Variants.array());
    Variant[] values = {
      null,
      Variant.of(Variants.emptyMetadata(), Variants.ofNull()),
      Variant.of(metadata, object),
      Variant.of(metadata, Variants.object(metadata)),
      Variant.of(metadata, explicitNull),
      Variant.of(metadata, emptyArray),
    };
    Path data = path.resolve("data").resolve("variants.parquet");
    java.nio.file.Files.createDirectories(data.getParent());
    DataWriter<Record> writer = Parquet.writeData(
      Files.localOutput(data.toFile())
    )
      .forTable(table)
      .variantShreddingFunc((id, name) -> type)
      .createWriterFunc(GenericParquetWriter::create)
      .build();
    try (writer) {
      for (int i = 0; i < values.length; i++) {
        var row = GenericRecord.create(table.schema());
        row.setField("id", (long) i);
        row.setField("payload", values[i]);
        writer.write(row);
      }
    }
    table.newFastAppend().appendFile(writer.toDataFile()).commit();
  }

  private static void writeGeospatial(
    Table table,
    Path path,
    FileFormat format,
    long id
  ) throws Exception {
    Path data = path
      .resolve("data")
      .resolve(
        "geospatial." + format.name().toLowerCase(java.util.Locale.ROOT)
      );
    java.nio.file.Files.createDirectories(data.getParent());
    var factory = new GenericFileWriterFactory.Builder(table)
      .dataFileFormat(format)
      .build();
    var writer = factory.newDataWriter(
      table.encryption().encrypt(Files.localOutput(data.toFile())),
      table.spec(),
      null
    );
    try (writer) {
      var row = GenericRecord.create(table.schema());
      row.setField("id", id);
      row.setField(
        "planar",
        ByteBuffer.wrap(
          HexFormat.of().parseHex("00000000013ff00000000000004000000000000000")
        )
      );
      row.setField(
        "geodesic",
        ByteBuffer.wrap(
          HexFormat.of().parseHex(
            "01b90b000000000000000008400000000000001040000000000000144000000" +
            "00000001840"
          )
        )
      );
      writer.write(row);
      var missing = GenericRecord.create(table.schema());
      missing.setField("id", id + 1L);
      writer.write(missing);
    }
    table.newFastAppend().appendFile(writer.toDataFile()).commit();
  }

  private static String geospatialHex(Record record, String field) {
    var value = (ByteBuffer) record.getField(field);
    if (value == null) {
      return "NULL";
    }
    var bytes = new byte[value.remaining()];
    value.duplicate().get(bytes);
    return HexFormat.of().formatHex(bytes);
  }

  private static String describeVariant(VariantValue value) {
    switch (value.type()) {
      case OBJECT -> {
        var object = value.asObject();
        var members = new TreeMap<String, String>();
        object
          .fieldNames()
          .forEach(name ->
            members.put(name, describeVariant(object.get(name)))
          );
        return members.toString();
      }
      case ARRAY -> {
        var array = value.asArray();
        var items = new ArrayList<String>();
        for (int i = 0; i < array.numElements(); i++) {
          items.add(describeVariant(array.get(i)));
        }
        return items.toString();
      }
      default -> {
        return value.type() + "(" + value.asPrimitive().get() + ")";
      }
    }
  }

  private static void delete(
    Table table,
    Path path,
    FileFormat dataFormat,
    FileFormat deleteFormat
  ) throws Exception {
    var delta = table.newRowDelta();
    int version = ((BaseTable) table).operations().current().formatVersion();
    try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
      for (FileScanTask task : tasks) {
        if (task.file().format() != dataFormat) continue;
        if (version >= 3) {
          var factory = OutputFileFactory.builderFor(table, 1, 1)
            .format(FileFormat.PUFFIN)
            .build();
          var writer = new BaseDVFileWriter(factory, ignored -> null);
          try (writer) {
            writer.delete(
              task.file().location(),
              0,
              task.spec(),
              task.file().partition()
            );
          }
          writer.result().deleteFiles().forEach(delta::addDeletes);
        } else {
          var factory = new GenericFileWriterFactory.Builder(table)
            .deleteFileFormat(deleteFormat)
            .build();
          var file = Files.localOutput(
            path
              .resolve("data")
              .resolve(deleteFormat.addExtension("java-delete"))
              .toFile()
          );
          var writer = factory.newPositionDeleteWriter(
            EncryptedFiles.plainAsEncryptedOutput(file),
            task.spec(),
            task.file().partition()
          );
          try (writer) {
            writer.write(
              PositionDelete.<Record>create().set(task.file().location(), 0L)
            );
          }
          delta.addDeletes(writer.toDeleteFile());
        }
      }
    }
    delta.commit();
  }

  private static void writeOrc(
    HadoopTables catalog,
    Path path,
    String root,
    String codec,
    String version
  ) throws Exception {
    Schema schema = new Schema(
      Types.NestedField.required(1, "id", Types.LongType.get()),
      Types.NestedField.optional(2, "message", Types.StringType.get()),
      Types.NestedField.required(3, "amount", Types.DecimalType.of(38, 4)),
      Types.NestedField.optional(4, "active", Types.BooleanType.get()),
      Types.NestedField.optional(
        5,
        "numbers",
        Types.ListType.ofOptional(10, Types.LongType.get())
      ),
      Types.NestedField.optional(
        6,
        "attributes",
        Types.MapType.ofOptional(
          11,
          12,
          Types.LongType.get(),
          Types.StringType.get()
        )
      ),
      Types.NestedField.required(7, "ts", Types.TimestampType.withZone()),
      Types.NestedField.required(8, "date", Types.DateType.get()),
      Types.NestedField.required(9, "uuid", Types.UUIDType.get())
    );
    Table table = catalog.create(
      schema,
      PartitionSpec.unpartitioned(),
      Map.of("format-version", version, "write.orc.compression-codec", codec),
      root
    );
    Path data = path.resolve("data").resolve("java.orc");
    java.nio.file.Files.createDirectories(data.getParent());
    DataWriter<Record> writer = new GenericFileWriterFactory.Builder(table)
      .dataFileFormat(FileFormat.ORC)
      .build()
      .newDataWriter(
        EncryptedFiles.plainAsEncryptedOutput(Files.localOutput(data.toFile())),
        table.spec(),
        null
      );
    try (writer) {
      for (int i = 0; i < 640; i++) {
        GenericRecord row = GenericRecord.create(table.schema());
        row.setField("id", i % 127 == 0 ? 9_007_199_254_740_993L + i : -i);
        row.setField("message", i % 7 == 0 ? null : "日本語-" + (i % 5));
        row.setField(
          "amount",
          new BigDecimal("-9999999999999999999999999999999999.1234")
        );
        row.setField("active", i % 3 == 0 ? null : i % 2 == 0);
        row.setField(
          "numbers",
          i % 3 == 0
            ? null
            : i % 3 == 1
              ? List.of()
              : Arrays.asList(7L, null, -8L)
        );
        Map<Long, String> attrs = new LinkedHashMap<>();
        attrs.put(Long.MAX_VALUE, "value");
        attrs.put(Long.MIN_VALUE, null);
        row.setField(
          "attributes",
          i % 3 == 0 ? null : i % 3 == 1 ? Map.of() : attrs
        );
        row.setField(
          "ts",
          OffsetDateTime.parse(
            i % 2 == 0
              ? "2024-11-18T10:00:00.123456Z"
              : "1969-12-31T23:59:58.750000Z"
          )
        );
        row.setField("date", LocalDate.of(1500, 3, 1));
        row.setField(
          "uuid",
          UUID.fromString("f79c3e09-677c-4bbd-a479-3f349cb785e7")
        );
        writer.write(row);
      }
    }
    table.newFastAppend().appendFile(writer.toDataFile()).commit();
  }

  private static void writeLegacyOrc(
    Configuration conf,
    Path directory
  ) throws Exception {
    for (boolean previous : new boolean[] { true, false }) {
      var type = TypeDescription.createStruct().addField(
        "reading",
        TypeDescription.createLong()
      );
      if (previous) type.addField("id", TypeDescription.createLong());
      var path = directory.resolve(previous ? "previous.orc" : "renamed.orc");
      var file = new org.apache.hadoop.fs.Path(path.toUri());
      var options = OrcFile.writerOptions(conf)
        .setSchema(type)
        .compress(CompressionKind.NONE);
      try (var writer = OrcFile.createWriter(file, options)) {
        var batch = type.createRowBatch();
        batch.size = 1;
        ((LongColumnVector) batch.cols[0]).vector[0] = previous ? 90L : 20L;
        if (previous) ((LongColumnVector) batch.cols[1]).vector[0] = 10L;
        writer.addRowBatch(batch);
      }
    }
  }

  private static void writeStripedOrc(
    Configuration conf,
    Path path
  ) throws Exception {
    var type = TypeDescription.createStruct()
      .addField(
        "id",
        TypeDescription.createLong().setAttribute("iceberg.id", "1")
      )
      .addField(
        "message",
        TypeDescription.createString().setAttribute("iceberg.id", "2")
      )
      .addField(
        "details",
        TypeDescription.createStruct()
          .setAttribute("iceberg.id", "3")
          .addField(
            "code",
            TypeDescription.createLong().setAttribute("iceberg.id", "4")
          )
      )
      .addField(
        "score",
        TypeDescription.createDouble().setAttribute("iceberg.id", "5")
      )
      .addField(
        "flag",
        TypeDescription.createBoolean().setAttribute("iceberg.id", "6")
      )
      .addField(
        "instant",
        TypeDescription.createTimestampInstant().setAttribute("iceberg.id", "7")
      )
      .addField(
        "label",
        TypeDescription.createString().setAttribute("iceberg.id", "8")
      );
    var file = new org.apache.hadoop.fs.Path(path.toUri());
    var options = OrcFile.writerOptions(conf)
      .setSchema(type)
      .compress(CompressionKind.NONE);
    var random = new Random(35);
    try (var writer = OrcFile.createWriter(file, options)) {
      for (int stripe = 0; stripe < 5; stripe++) {
        var batch = type.createRowBatch();
        var id = (LongColumnVector) batch.cols[0];
        var message = (BytesColumnVector) batch.cols[1];
        var details = (StructColumnVector) batch.cols[2];
        var code = (LongColumnVector) details.fields[0];
        var score = (DoubleColumnVector) batch.cols[3];
        var flag = (LongColumnVector) batch.cols[4];
        var instant = (TimestampColumnVector) batch.cols[5];
        var label = (BytesColumnVector) batch.cols[6];
        for (int i = 0; i < 64; i++) {
          int row = stripe * 64 + i;
          id.vector[i] = row;
          byte[] payload = new byte[256];
          random.nextBytes(payload);
          message.setVal(
            i,
            HexFormat.of()
              .formatHex(payload)
              .getBytes(java.nio.charset.StandardCharsets.UTF_8)
          );
          details.noNulls = false;
          details.isNull[i] = stripe == 2 || (stripe == 0 && i % 16 == 0);
          code.vector[i] = row;
          score.vector[i] =
            row == 0
              ? -0.0
              : row == 1
                ? 0.0
                : row == 128
                  ? Double.NaN
                  : row + 0.5;
          flag.vector[i] = stripe == 3 ? 1 : 0;
          instant.set(
            i,
            java.sql.Timestamp.from(
              java.time.Instant.ofEpochSecond(row - 128, 123_456_789)
            )
          );
          label.setVal(
            i,
            ("stripe" + stripe + "猫".repeat(400)).getBytes(
              java.nio.charset.StandardCharsets.UTF_8
            )
          );
        }
        batch.size = 64;
        writer.addRowBatch(batch);
        if (stripe < 4) writer.writeIntermediateFooter();
      }
    }
  }

  private static void writeIndexedOrc(
    Configuration conf,
    Path path,
    CompressionKind codec,
    boolean encrypted,
    boolean bloom
  ) throws Exception {
    var type = TypeDescription.fromString(
      "struct<id:bigint,payload:string,details:struct<code:bigint,flag:boole" +
      "an,tag:string>," +
        "items:array<int>,lookup:map<string,double>,price:decimal(20,4),inst" +
        "ant:timestamp with local time zone,score:double,blob:binary>"
    );
    for (int column = 1; column <= type.getMaximumId(); column++) {
      type
        .findSubtype(column)
        .setAttribute("iceberg.id", Integer.toString(column));
    }
    var file = new org.apache.hadoop.fs.Path(path.toUri());
    var keys = orcFixtureKeys();
    int rows = 4029;
    int stride = 1003;
    var options = OrcFile.writerOptions(conf)
      .setSchema(type)
      .compress(codec)
      .stripeSize(64 * 1024 * 1024)
      .rowIndexStride(stride)
      .bufferSize(16_384)
      .enforceBufferSize();
    if (encrypted) options
      .encrypt("message_key:payload;details_key:details")
      .masks("nullify:payload,details")
      .setKeyProvider(keys);
    if (bloom) options
      .bloomFilterColumns(
        "id,details.code,details.tag,price,instant,score,blob"
      )
      .bloomFilterFpp(0.000001)
      .bloomFilterVersion(OrcFile.BloomFilterVersion.ORIGINAL);
    var random = new Random(181);
    try (var writer = OrcFile.createWriter(file, options)) {
      for (int start = 0; start < rows; start += 512) {
        var batch = type.createRowBatch(512);
        var id = (LongColumnVector) batch.cols[0];
        var payload = (BytesColumnVector) batch.cols[1];
        var details = (StructColumnVector) batch.cols[2];
        var code = (LongColumnVector) details.fields[0];
        var flag = (LongColumnVector) details.fields[1];
        var tag = (BytesColumnVector) details.fields[2];
        var items = (ListColumnVector) batch.cols[3];
        var lookup = (MapColumnVector) batch.cols[4];
        var price = (DecimalColumnVector) batch.cols[5];
        var instant = (TimestampColumnVector) batch.cols[6];
        var score = (DoubleColumnVector) batch.cols[7];
        var blob = (BytesColumnVector) batch.cols[8];
        batch.size = Math.min(512, rows - start);
        for (int i = 0; i < batch.size; i++) {
          int row = start + i;
          id.vector[i] = row;
          byte[] bytes = new byte[255 + (row % 3)];
          random.nextBytes(bytes);
          payload.setVal(
            i,
            HexFormat.of()
              .formatHex(bytes)
              .getBytes(java.nio.charset.StandardCharsets.UTF_8)
          );
          details.noNulls = false;
          details.isNull[i] = row % 19 == 0;
          code.vector[i] = -row;
          flag.vector[i] = row % 11 == 0 ? 1 : 0;
          tag.setVal(
            i,
            ((bloom ? "猫tag" : "tag") + (row % 5)).getBytes(
              java.nio.charset.StandardCharsets.UTF_8
            )
          );
          items.offsets[i] = items.childCount;
          items.lengths[i] = row % 4 == 0 ? 0 : 1;
          if (items.lengths[i] != 0) ((LongColumnVector) items.child).vector[
            items.childCount++
          ] = row * 7;
          lookup.offsets[i] = lookup.childCount;
          lookup.lengths[i] = 1;
          ((BytesColumnVector) lookup.keys).setVal(
            lookup.childCount,
            new byte[] { 'k' }
          );
          ((DoubleColumnVector) lookup.values).vector[lookup.childCount++] =
            row + 0.25;
          price.set(
            i,
            HiveDecimal.create(
              row + (bloom && row % 3 == 0 ? ".0000" : ".1234")
            )
          );
          instant.set(
            i,
            java.sql.Timestamp.from(
              java.time.Instant.ofEpochSecond(row - 2301L, 101_234_567)
            )
          );
          score.vector[i] = row == 2300 ? -0.0 : row == 2301 ? 0.0 : row + 0.25;
          blob.setVal(
            i,
            ("バイト" + row * 2).getBytes(
              java.nio.charset.StandardCharsets.UTF_8
            )
          );
        }
        writer.addRowBatch(batch);
      }
    }
    var readerOptions = OrcFile.readerOptions(conf);
    if (encrypted) readerOptions.setKeyProvider(keys);
    var filter = SearchArgumentFactory.newBuilder()
      .equals("id", PredicateLeaf.Type.LONG, 2301L)
      .build();
    try (
      var reader = OrcFile.createReader(file, readerOptions);
      var records = reader.rows(
        reader.options().searchArgument(filter, new String[] { "id" })
      )
    ) {
      if (
        reader.getStripes().size() != 1 || reader.getRowIndexStride() != stride
      ) throw new IllegalStateException("Unexpected ORC fixture layout");
      var batch = reader.getSchema().createRowBatch();
      int read = 0;
      while (records.nextBatch(batch)) {
        var ids = (LongColumnVector) batch.cols[0];
        for (int i = 0; i < batch.size; i++) {
          if (
            ids.vector[i] < 2L * stride || ids.vector[i] >= 3L * stride
          ) throw new IllegalStateException("Read an excluded row group");
        }
        read += batch.size;
      }
      if (read != stride) throw new IllegalStateException(
        "Unexpected ORC candidate count " + read
      );
      var stripe = reader.getStripes().get(0);
      System.out.println(
        stripe.getOffset() + "\t" + stripe.getIndexLength() + "\t" + read
      );
    }
  }

  private static InMemoryKeystore orcFixtureKeys() throws Exception {
    return new InMemoryKeystore()
      .addKey("message_key", EncryptionAlgorithm.AES_CTR_128, new byte[16])
      .addKey("details_key", EncryptionAlgorithm.AES_CTR_256, new byte[32]);
  }

  private static void readNativeEncryptedOrc(
    Configuration conf,
    Path path,
    boolean useKeys
  ) throws Exception {
    var options = OrcFile.readerOptions(conf);
    if (useKeys) options.setKeyProvider(orcFixtureKeys());
    try (
      var reader = OrcFile.createReader(
        new org.apache.hadoop.fs.Path(path.toUri()),
        options
      );
      var rows = reader.rows()
    ) {
      System.out.println(
        "stats\t" + reader.getStatistics()[2].getNumberOfValues()
      );
      var bounds = (org.apache.orc.IntegerColumnStatistics)
        reader.getStatistics()[1];
      System.out.println(
        "bounds\t" + bounds.getMinimum() + "\t" + bounds.getMaximum() +
        "\t" + bounds.getSum()
      );
      var batch = reader.getSchema().createRowBatch();
      while (rows.nextBatch(batch)) {
        var ids = (LongColumnVector) batch.cols[0];
        var text = (BytesColumnVector) batch.cols[1];
        for (int index = 0; index < batch.size; index++) {
          int position = text.isRepeating ? 0 : index;
          String value =
            !text.noNulls && text.isNull[position]
              ? "null"
              : new String(
                  text.vector[position],
                  text.start[position],
                  text.length[position],
                  java.nio.charset.StandardCharsets.UTF_8
                );
          System.out.println(ids.vector[index] + "\t" + value);
        }
      }
    }
  }

  private static void inspectOrcDecimals(Configuration conf, Path path)
    throws Exception {
    var file = new org.apache.hadoop.fs.Path(path.toUri());
    try (
      var reader = OrcFile.createReader(file, OrcFile.readerOptions(conf));
      var rows = reader.rows()
    ) {
      var batch = reader.getSchema().createRowBatch();
      while (rows.nextBatch(batch)) {
        var values = (DecimalColumnVector) batch.cols[0];
        for (int index = 0; index < batch.size; index++) {
          int position = values.isRepeating ? 0 : index;
          if (!values.noNulls && values.isNull[position]) {
            System.out.println("null");
          } else {
            System.out.println(
              values.vector[position]
                .getHiveDecimal()
                .bigDecimalValue()
                .toPlainString()
            );
          }
        }
      }
    }
  }

  private static void inspectOrcFixtureMetrics(
    Configuration conf,
    Path path
  ) throws Exception {
    var options = OrcFile.readerOptions(conf).setKeyProvider(orcFixtureKeys());
    try (
      var reader = OrcFile.createReader(
        new org.apache.hadoop.fs.Path(path.toUri()),
        options
      )
    ) {
      var stats = reader.getStatistics();
      for (int column = 0; column < stats.length; column++) {
        String id = reader
          .getSchema()
          .findSubtype(column)
          .getAttributeValue("iceberg.id");
        if (id != null) System.out.println(
          "size\t" + id + "\t" + stats[column].getBytesOnDisk()
        );
      }
      for (var stripe : reader.getStripes()) {
        System.out.println(
          "stripe\t" +
            stripe.getOffset() +
            "\t" +
            (stripe.getIndexLength() +
              stripe.getDataLength() +
              stripe.getFooterLength())
        );
        var encryptedKeys = stripe.getEncryptedLocalKeys();
        if (encryptedKeys == null) continue;
        for (byte[] key : encryptedKeys)
          System.out.println("key\t" + HexFormat.of().formatHex(key));
      }
    }
  }

  private static void mergeOrcFixtures(
    Configuration conf,
    Path path,
    String[] input
  ) throws Exception {
    var options = OrcFile.writerOptions(conf).setKeyProvider(orcFixtureKeys());
    var sources = Arrays.stream(input)
      .map(item -> new org.apache.hadoop.fs.Path(Path.of(item).toUri()))
      .toList();
    var merged = OrcFile.mergeFiles(
      new org.apache.hadoop.fs.Path(path.toUri()),
      options,
      sources
    );
    if (!merged.equals(sources)) throw new IllegalStateException(
      "ORC merge skipped an input file"
    );
  }

  private static void writeEncryptedOrcLineage(
    HadoopTables catalog,
    Configuration conf,
    Path path,
    String root
  ) throws Exception {
    var table = catalog.create(
      SCHEMA,
      PartitionSpec.unpartitioned(),
      Map.of("format-version", "3"),
      root
    );
    var source = path.resolve("data").resolve("lineage-source.parquet");
    java.nio.file.Files.createDirectories(source.getParent());
    var sourceWriter = new GenericFileWriterFactory.Builder(table)
      .dataFileFormat(FileFormat.PARQUET)
      .build()
      .newDataWriter(
        EncryptedFiles.plainAsEncryptedOutput(
          Files.localOutput(source.toFile())
        ),
        table.spec(),
        null
      );
    try (sourceWriter) {
      for (long id : new long[] { 7, 8 }) {
        var row = GenericRecord.create(table.schema());
        row.setField("id", id);
        row.setField("message", "row-" + id);
        sourceWriter.write(row);
      }
    }
    var original = sourceWriter.toDataFile();
    table.newFastAppend().appendFile(original).commit();

    var type = TypeDescription.createStruct()
      .addField(
        "id",
        TypeDescription.createLong().setAttribute("iceberg.id", "1")
      )
      .addField(
        "message",
        TypeDescription.createString().setAttribute("iceberg.id", "2")
      )
      .addField(
        "_row_id",
        TypeDescription.createLong().setAttribute(
          "iceberg.id",
          String.valueOf(MetadataColumns.ROW_ID.fieldId())
        )
      )
      .addField(
        "_last_updated_sequence_number",
        TypeDescription.createLong().setAttribute(
          "iceberg.id",
          String.valueOf(MetadataColumns.LAST_UPDATED_SEQUENCE_NUMBER.fieldId())
        )
      );
    var keys = orcFixtureKeys().addKey(
      "sequence_key",
      EncryptionAlgorithm.AES_CTR_256,
      new byte[32]
    );
    var options = OrcFile.writerOptions(conf)
      .setSchema(type)
      .setKeyProvider(keys)
      .encrypt(
        "message_key:message;details_key:_row_id;sequence_key:_last_updated_" +
        "sequence_number"
      );
    var destination = path.resolve("data").resolve("lineage.orc");
    try (
      var writer = OrcFile.createWriter(
        new org.apache.hadoop.fs.Path(destination.toUri()),
        options
      )
    ) {
      var batch = type.createRowBatch();
      for (int i = 0; i < 2; i++) {
        long id = 8 - i;
        ((LongColumnVector) batch.cols[0]).vector[i] = id;
        ((BytesColumnVector) batch.cols[1]).setVal(
          i,
          ("row-" + id).getBytes(java.nio.charset.StandardCharsets.UTF_8)
        );
        ((LongColumnVector) batch.cols[2]).vector[i] = 1 - i;
        ((LongColumnVector) batch.cols[3]).vector[i] = table
          .currentSnapshot()
          .sequenceNumber();
      }
      batch.size = 2;
      writer.addRowBatch(batch);
    }
    var rewritten = DataFiles.builder(table.spec())
      .withPath(destination.toUri().toString())
      .withFormat(FileFormat.ORC)
      .withRecordCount(2L)
      .withFileSizeInBytes(java.nio.file.Files.size(destination))
      .build();
    table.newRewrite().deleteFile(original).addFile(rewritten).commit();
  }

  private static void writeEncryptedOrc(
    HadoopTables catalog,
    Configuration conf,
    Path path,
    String root
  ) throws Exception {
    var schema = new Schema(
      Types.NestedField.required(1, "id", Types.LongType.get()),
      Types.NestedField.required(2, "message", Types.StringType.get()),
      Types.NestedField.optional(
        3,
        "details",
        Types.StructType.of(
          Types.NestedField.required(4, "code", Types.LongType.get())
        )
      )
    );
    var table = catalog.create(
      schema,
      PartitionSpec.unpartitioned(),
      Map.of("format-version", "2"),
      root
    );
    var keys = orcFixtureKeys();
    var type = TypeDescription.createStruct()
      .addField(
        "id",
        TypeDescription.createLong().setAttribute("iceberg.id", "1")
      )
      .addField(
        "message",
        TypeDescription.createString().setAttribute("iceberg.id", "2")
      )
      .addField(
        "details",
        TypeDescription.createStruct()
          .setAttribute("iceberg.id", "3")
          .addField(
            "code",
            TypeDescription.createLong().setAttribute("iceberg.id", "4")
          )
      );
    var data = path.resolve("data").resolve("encrypted.orc");
    java.nio.file.Files.createDirectories(data.getParent());
    var file = new org.apache.hadoop.fs.Path(data.toUri());
    var options = OrcFile.writerOptions(conf)
      .setSchema(type)
      .compress(CompressionKind.ZLIB)
      .encrypt("message_key:message;details_key:details")
      .masks("nullify:message,details")
      .setKeyProvider(keys);
    int stripeRows = 96;
    try (var writer = OrcFile.createWriter(file, options)) {
      var random = new Random(21);
      for (int stripe = 0; stripe < 2; stripe++) {
        var batch = type.createRowBatch();
        var id = (LongColumnVector) batch.cols[0];
        var message = (BytesColumnVector) batch.cols[1];
        var details = (StructColumnVector) batch.cols[2];
        var code = (LongColumnVector) details.fields[0];
        for (int i = 0; i < stripeRows; i++) {
          id.vector[i] = stripe * stripeRows + i;
          byte[] randomBytes = new byte[256];
          random.nextBytes(randomBytes);
          message.setVal(
            i,
            HexFormat.of()
              .formatHex(randomBytes)
              .getBytes(java.nio.charset.StandardCharsets.UTF_8)
          );
          code.vector[i] = -id.vector[i];
        }
        batch.size = stripeRows;
        writer.addRowBatch(batch);
        if (stripe == 0) writer.writeIntermediateFooter();
      }
    }
    table
      .newFastAppend()
      .appendFile(
        DataFiles.builder(table.spec())
          .withPath(data.toUri().toString())
          .withFormat(FileFormat.ORC)
          .withRecordCount(2L * stripeRows)
          .withFileSizeInBytes(java.nio.file.Files.size(data))
          .build()
      )
      .commit();
    for (boolean withKey : new boolean[] { false, true }) {
      var readerOptions = OrcFile.readerOptions(conf);
      if (withKey) readerOptions.setKeyProvider(keys);
      try (
        var reader = OrcFile.createReader(file, readerOptions);
        var rows = reader.rows()
      ) {
        if (reader.getStripes().size() != 2) throw new IllegalStateException(
          "Expected two encrypted ORC stripes"
        );
        var batch = reader.getSchema().createRowBatch();
        int seen = 0;
        while (rows.nextBatch(batch)) {
          var id = (LongColumnVector) batch.cols[0];
          var message = (BytesColumnVector) batch.cols[1];
          var details = (StructColumnVector) batch.cols[2];
          var code = (LongColumnVector) details.fields[0];
          for (int i = 0; i < batch.size; i++, seen++) {
            if (id.vector[i] != seen) throw new IllegalStateException(
              "Unexpected ORC public column"
            );
            if (withKey) {
              System.out.println(
                id.vector[i] +
                  "\t" +
                  message.toString(i) +
                  "\t" +
                  code.vector[i]
              );
            } else if (
              message.noNulls ||
              !message.isNull[message.isRepeating ? 0 : i] ||
              details.noNulls ||
              !details.isNull[details.isRepeating ? 0 : i]
            ) {
              throw new IllegalStateException("Expected null ORC masks");
            }
          }
        }
        if (seen != 2 * stripeRows) throw new IllegalStateException(
          "Unexpected ORC row count"
        );
      }
    }
  }

  private static void writeEncryptedOrcDeletes(
    Table table,
    Configuration conf,
    Path path,
    String message
  ) throws Exception {
    var dataFile = table
      .currentSnapshot()
      .addedDataFiles(table.io())
      .iterator()
      .next();
    var keys = orcFixtureKeys();
    var positions = TypeDescription.createStruct()
      .addField(
        "file_path",
        TypeDescription.createString().setAttribute(
          "iceberg.id",
          String.valueOf(MetadataColumns.DELETE_FILE_PATH.fieldId())
        )
      )
      .addField(
        "pos",
        TypeDescription.createLong().setAttribute(
          "iceberg.id",
          String.valueOf(MetadataColumns.DELETE_FILE_POS.fieldId())
        )
      );
    var positionPath = path.resolve("data").resolve("encrypted-positions.orc");
    var positionOptions = OrcFile.writerOptions(conf)
      .setSchema(positions)
      .encrypt("message_key:file_path,pos")
      .masks("nullify:file_path,pos")
      .setKeyProvider(keys);
    try (
      var writer = OrcFile.createWriter(
        new org.apache.hadoop.fs.Path(positionPath.toUri()),
        positionOptions
      )
    ) {
      var batch = positions.createRowBatch();
      ((BytesColumnVector) batch.cols[0]).setVal(
        0,
        dataFile.location().getBytes(java.nio.charset.StandardCharsets.UTF_8)
      );
      ((LongColumnVector) batch.cols[1]).vector[0] = 3L;
      batch.size = 1;
      writer.addRowBatch(batch);
    }
    var equality = TypeDescription.createStruct().addField(
      "message",
      TypeDescription.createString().setAttribute("iceberg.id", "2")
    );
    var equalityPath = path.resolve("data").resolve("encrypted-equality.orc");
    var equalityOptions = OrcFile.writerOptions(conf)
      .setSchema(equality)
      .encrypt("message_key:message")
      .masks("nullify:message")
      .setKeyProvider(keys);
    try (
      var writer = OrcFile.createWriter(
        new org.apache.hadoop.fs.Path(equalityPath.toUri()),
        equalityOptions
      )
    ) {
      var batch = equality.createRowBatch();
      ((BytesColumnVector) batch.cols[0]).setVal(
        0,
        message.getBytes(java.nio.charset.StandardCharsets.UTF_8)
      );
      batch.size = 1;
      writer.addRowBatch(batch);
    }
    table
      .newRowDelta()
      .addDeletes(
        FileMetadata.deleteFileBuilder(table.spec())
          .ofPositionDeletes()
          .withFormat(FileFormat.ORC)
          .withPath(positionPath.toUri().toString())
          .withRecordCount(1L)
          .withFileSizeInBytes(java.nio.file.Files.size(positionPath))
          .build()
      )
      .addDeletes(
        FileMetadata.deleteFileBuilder(table.spec())
          .ofEqualityDeletes(2)
          .withFormat(FileFormat.ORC)
          .withPath(equalityPath.toUri().toString())
          .withRecordCount(1L)
          .withFileSizeInBytes(java.nio.file.Files.size(equalityPath))
          .build()
      )
      .commit();
  }

  private static void encryptOrcPartitionStatistics(
    Table table,
    Configuration conf,
    Path path
  ) throws Exception {
    long snapshot = table.currentSnapshot().snapshotId();
    var plain = table
      .partitionStatisticsFiles()
      .stream()
      .filter(item -> item.snapshotId() == snapshot)
      .findFirst()
      .orElseThrow();
    var encrypted = path
      .resolve("metadata")
      .resolve("encrypted-partition-stats.orc");
    try (
      var reader = OrcFile.createReader(
        new org.apache.hadoop.fs.Path(plain.path()),
        OrcFile.readerOptions(conf)
      );
      var rows = reader.rows()
    ) {
      var type = reader.getSchema();
      var writerOptions = OrcFile.writerOptions(conf)
        .setSchema(type)
        .encrypt("message_key:data_record_count")
        .masks("nullify:data_record_count")
        .setKeyProvider(orcFixtureKeys());
      try (
        var writer = OrcFile.createWriter(
          new org.apache.hadoop.fs.Path(encrypted.toUri()),
          writerOptions
        )
      ) {
        var batch = type.createRowBatch();
        while (rows.nextBatch(batch)) writer.addRowBatch(batch);
      }
    }
    table
      .updatePartitionStatistics()
      .setPartitionStatistics(
        ImmutableGenericPartitionStatisticsFile.builder()
          .snapshotId(snapshot)
          .path(encrypted.toUri().toString())
          .fileSizeInBytes(java.nio.file.Files.size(encrypted))
          .build()
      )
      .commit();
  }

  private static void writeOrcPartitionStatistics(
    Table table,
    Path root
  ) throws Exception {
    var partitionType = Partitioning.partitionType(table);
    var schema = PartitionStatistics.schema(
      partitionType,
      ((BaseTable) table).operations().current().formatVersion()
    );
    var output = Files.localOutput(
      root.resolve("metadata").resolve("java-partition-stats.orc").toFile()
    );
    // Java's metadata writer supports Avro and Parquet. Reuse its computed
    // records for the ORC fixture.
    try (
      var stats = table.newPartitionStatisticsScan().scan();
      var writer = ORC.write(output)
        .schema(schema)
        .createWriterFunc(GenericOrcWriter::buildWriter)
        .<Record>build()
    ) {
      for (var item : stats) {
        var row = GenericRecord.create(schema);
        var partition = GenericRecord.create(partitionType);
        for (int i = 0; i < partitionType.fields().size(); i++) partition.set(
          i,
          item.partition().get(i, Object.class)
        );
        row.set(0, partition);
        for (int i = 1; i < schema.columns().size(); i++) row.set(
          i,
          item.get(i, Object.class)
        );
        writer.add(row);
      }
    }
    var statistics = ImmutableGenericPartitionStatisticsFile.builder()
      .snapshotId(table.currentSnapshot().snapshotId())
      .path(output.location())
      .fileSizeInBytes(output.toInputFile().getLength())
      .build();
    table
      .updatePartitionStatistics()
      .setPartitionStatistics(statistics)
      .commit();
  }

  private static void append(
    Table table,
    Path path,
    FileFormat format,
    long id,
    String message
  ) throws Exception {
    table
      .newFastAppend()
      .appendFile(writeRowFile(table, path, format, id, message))
      .commit();
  }

  private static DataFile writeRowFile(
    Table table,
    Path path,
    FileFormat format,
    long id,
    String message
  ) throws Exception {
    GenericRecord row = GenericRecord.create(table.schema());
    row.setField("id", id);
    row.setField("message", message);
    return writeRecordFile(table, path, format, row);
  }

  private static DataFile writeRecordFile(
    Table table,
    Path path,
    FileFormat format,
    Record row
  ) throws Exception {
    return writeRecords(table, path, format, List.of(row));
  }

  private static DataFile writeRecords(
    Table table,
    Path path,
    FileFormat format,
    List<? extends Record> rows
  ) throws Exception {
    var partition = new PartitionKey(table.spec(), table.schema());
    partition.partition(rows.get(0));
    var factory = new GenericFileWriterFactory.Builder(table)
      .dataFileFormat(format)
      .build();
    String name =
      UUID.randomUUID() +
      "." +
      format.name().toLowerCase(java.util.Locale.ROOT);
    Path data = path.resolve("data").resolve(name);
    java.nio.file.Files.createDirectories(data.getParent());
    DataWriter<Record> writer = factory.newDataWriter(
      EncryptedFiles.plainAsEncryptedOutput(Files.localOutput(data.toFile())),
      table.spec(),
      partition
    );
    try (writer) {
      for (var row : rows) writer.write(row);
    }
    return writer.toDataFile();
  }
}
