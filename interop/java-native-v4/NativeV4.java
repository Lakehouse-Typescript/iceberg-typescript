package org.apache.iceberg;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.deletes.BaseDVFileWriter;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.hadoop.HadoopFileIO;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.io.FileAppender;
import org.apache.iceberg.io.OutputFileFactory;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.LocationUtil;

class NativeV4 {
  private static void check(boolean condition, String message) {
    if (!condition) {
      throw new AssertionError(message);
    }
  }

  private static void readTypeScript(
      String location, List<Integer> expected, int deletes) throws Exception {
    var conf = new Configuration();
    // Match the plain local files produced by the TypeScript writer.
    conf.set("fs.file.impl", "org.apache.hadoop.fs.RawLocalFileSystem");
    conf.setBoolean("fs.file.impl.disable.cache", true);
    try (var io = new HadoopFileIO(conf)) {
      Table table = new BaseTable(
          new StaticTableOperations(location, io), "typescript");
      check(table.currentSnapshot().rootManifestLocation().startsWith(
          "metadata/"), "Expected a relative native v4 root manifest");
      try (var tasks = table.newScan().planFiles()) {
        var task = tasks.iterator().next();
        check(task.file().firstRowId() == 0L, "Unexpected first row ID");
        if (deletes == 0) {
          check(task.file().dataSequenceNumber() == 0L,
              "Expected inherited data sequence number");
          check(task.file().fileSequenceNumber() == 0L,
              "Expected inherited file sequence number");
        }
        check(task.deletes().size() == deletes, "Unexpected delete files");
      }
      List<Integer> ids = new ArrayList<>();
      try (var rows = IcebergGenerics.read(table).select("id").build()) {
        for (var row : rows) {
          ids.add((Integer) row.getField("id"));
        }
      }
      check(ids.equals(expected), "Unexpected TypeScript rows: " + ids);
    }
  }

  private static Table createJavaTable(Path location, int version) {
    var schema = new Schema(
        Types.NestedField.required(1, "id", Types.IntegerType.get()));
    return new HadoopTables().create(schema,
        PartitionSpec.unpartitioned(),
        Map.of("format-version", String.valueOf(version)),
        location.toUri().toString());
  }

  private static DataFile appendJavaRows(
      Table table, Path path, List<Integer> ids) throws Exception {
    var output = table.io().newOutputFile(
        path.toUri().toString());
    FileAppender<Record> writer = Parquet.write(output).schema(table.schema())
        .createWriterFunc(GenericParquetWriter::create).build();
    try (writer) {
      for (int id : ids) {
        var row = GenericRecord.create(table.schema());
        row.setField("id", id);
        writer.add(row);
      }
    }
    var file = DataFiles.builder(table.spec())
        .withPath(output.location()).withFileSizeInBytes(writer.length())
        .withMetrics(writer.metrics()).build();
    table.newAppend().appendFile(file).commit();
    return file;
  }

  private static void writeJava(Path location) throws Exception {
    var table = createJavaTable(location, 4);
    appendJavaRows(table, location.resolve("data/java.parquet"), List.of(7, 8));
    check(table.currentSnapshot().rootManifestLocation() != null,
        "Expected a Java native v4 root manifest");
    var ops = ((HasTableOperations) table).operations();
    Files.writeString(
        location.resolve("metadata-location.txt"),
        ops.current().metadataFileLocation());
    writeJavaDeletionVector(location, table, ops);
  }

  private static DeleteFile writeVector(
      Table table, String dataPath, StructLike partition) throws Exception {
    var factory = OutputFileFactory.builderFor(table, 1, 1)
        .format(FileFormat.PUFFIN).build();
    var writer = new BaseDVFileWriter(factory, ignored -> null);
    try (writer) {
      writer.delete(dataPath, 0L, table.spec(), partition);
    }
    return writer.result().deleteFiles().getFirst();
  }

  private static void writeJavaDeletionVector(
      Path location, Table table, TableOperations ops) throws Exception {
    TrackedFile data;
    try (var tasks = table.newScan().planFiles()) {
      data = TrackedFileAdapters.asTrackedFileUnchecked(
          tasks.iterator().next().file());
    }
    var blob = writeVector(table, data.location(), data.partition());
    var vector = DeletionVectorStruct.builder()
        .location(LocationUtil.relativizeLocation(table.location(),
            blob.location()))
        .offset(blob.contentOffset()).sizeInBytes(blob.contentSizeInBytes())
        .cardinality(blob.recordCount()).keyMetadata(blob.keyMetadata())
        .build();

    // Publish the vector with Java's v4 manifest writer.
    var base = ops.current();
    var parent = table.currentSnapshot();
    long snapshotId = ops.newSnapshotId();
    long sequence = base.lastSequenceNumber() + 1;
    long rowId = base.nextRowId();
    String root = "metadata/java-vector.parquet";
    var output = table.io().newOutputFile(LocationUtil.resolveLocation(
        table.location(), root));
    var manifest = V4ManifestWriter.createRoot(ops.encryption().encrypt(output),
        base.specsById(), Types.StructType.of(), Map.of(),
        table.schema().schemaId(),
        snapshotId, sequence, rowId);
    try (manifest) {
      manifest.replace(data);
      manifest.modify(data, vector);
    }
    var snapshot = new BaseSnapshot(sequence, snapshotId, parent.snapshotId(),
        parent.timestampMillis() + 1, DataOperations.DELETE, Map.of(),
        table.schema().schemaId(), null, root, rowId, 0L, null);
    ops.commit(base, TableMetadata.buildFrom(base).setBranchSnapshot(
        snapshot, SnapshotRef.MAIN_BRANCH).build());
    Files.writeString(location.resolve("vector-metadata-location.txt"),
        ops.current().metadataFileLocation());
  }

  private static void writeJavaUpgrade(Path location) throws Exception {
    var table = createJavaTable(location, 3);
    var legacy = appendJavaRows(table, location.resolve("data/legacy.parquet"),
        List.of(11, 12));
    table.newRowDelta().addDeletes(writeVector(table, legacy.location(),
        legacy.partition())).commit();
    table.updateProperties().set("format-version", "4").commit();
    appendJavaRows(table, location.resolve("data/native.parquet"), List.of(13));
    var ops = ((HasTableOperations) table).operations();
    Files.writeString(location.resolve("metadata-location.txt"),
        ops.current().metadataFileLocation());
  }

  private static void readUpgradedTable(String location) throws Exception {
    try (var io = new HadoopFileIO(new Configuration())) {
      Table table = new BaseTable(
          new StaticTableOperations(location, io), "upgraded");
      var specs = new HashSet<Integer>();
      var rowIds = new HashSet<Long>();
      try (var tasks = table.newScan().planFiles()) {
        for (var task : tasks) {
          specs.add(task.spec().specId());
          rowIds.add(task.file().firstRowId());
        }
      }
      check(specs.equals(Set.of(0, 1)), "Unexpected partition specs: " + specs);
      check(rowIds.equals(Set.of(0L, 3L)),
          "Unexpected first row IDs: " + rowIds);
      var ids = new ArrayList<Integer>();
      try (var rows = IcebergGenerics.read(table).select("id").build()) {
        for (var row : rows) {
          ids.add((Integer) row.getField("id"));
        }
      }
      ids.sort(Integer::compareTo);
      check(ids.equals(List.of(3, 4, 6)), "Unexpected upgraded rows: " + ids);
    }
  }

  private static void readInheritedManifestReference(String location)
      throws Exception {
    try (var io = new HadoopFileIO(new Configuration())) {
      Table table = new BaseTable(
          new StaticTableOperations(location, io), "inherited");
      var current = table.currentSnapshot();
      check(current.rootManifestLocation() != null, "Expected a native root");
      var parent = table.snapshot(current.parentId());
      check(parent.rootManifestLocation() == null &&
          parent.dataManifests(io).size() == 1,
          "Expected the original legacy manifest in the parent snapshot");
      expectScanFailure(table, IllegalArgumentException.class,
          "Cannot read manifest with format version 0");
    }
  }

  private static void expectScanFailure(Table table,
      Class<? extends RuntimeException> type, String message) throws Exception {
    try (var tasks = table.newScan().planFiles()) {
      tasks.iterator().hasNext();
    } catch (RuntimeException error) {
      if (type.isInstance(error) && error.getMessage().contains(message)) {
        return;
      }
      throw error;
    }
    throw new AssertionError("Expected Java scan to report: " + message);
  }

  private static void readInheritedDeletes(String location) throws Exception {
    try (var io = new HadoopFileIO(new Configuration())) {
      Table table = new BaseTable(
          new StaticTableOperations(location, io), "inherited-deletes");
      expectScanFailure(table, UnsupportedOperationException.class,
          "v3 and earlier deletes are not yet supported");
    }
  }

  private static void readEvolvedPartition(String location) throws Exception {
    try (var io = new HadoopFileIO(new Configuration())) {
      Table table = new BaseTable(
          new StaticTableOperations(location, io), "reserved");
      List<Integer> partitions = new ArrayList<>();
      try (var tasks = table.newScan().includeColumnStats()
          .filter(Expressions.equal("id", 15)).planFiles()) {
        for (var task : tasks) {
          partitions.add(task.file().partition().get(0, Integer.class));
        }
      }
      check(partitions.equals(List.of(15)),
          "Unexpected partitions: " + partitions);
    }
  }

  private static void readFinalizedTable(String location) throws Exception {
    try (var io = new HadoopFileIO(new Configuration())) {
      Table table = new BaseTable(
          new StaticTableOperations(location, io), "finalized");
      List<Integer> ids = new ArrayList<>();
      try (var rows = IcebergGenerics.read(table).select("id").build()) {
        for (var row : rows) {
          ids.add((Integer) row.getField("id"));
        }
      }
      ids.sort(Integer::compareTo);
      check(ids.equals(List.of(9, 10)), "Unexpected finalized rows: " + ids);
    }
  }

  public static void main(String[] args) throws Exception {
    readTypeScript(args[0], List.of(1, 2), 0);
    readTypeScript(args[1], List.of(2), 1);
    readInheritedManifestReference(args[2]);
    readUpgradedTable(args[3]);
    readInheritedDeletes(args[4]);
    writeJava(Path.of(args[5]));
    writeJavaUpgrade(Path.of(args[5]).resolve("upgraded"));
    readEvolvedPartition(args[6]);
    readFinalizedTable(args[7]);
  }
}
