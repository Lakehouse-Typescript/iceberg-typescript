// Emulates the cloud side of the platform scenarios with Apache Iceberg Java:
//
//   serve       an Iceberg REST catalog, standing in for AWS Glue, Databricks
//               Unity Catalog and Google BigLake. A warehouse argument
//               negotiates a Glue-style catalog prefix.
//   insert, delete, update, add-column, scan
//               table changes and reads as Athena, Databricks SQL or BigQuery
//               would make them, through the REST catalog.
//
// Storage is the local file system. Arguments are one JSON object.
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.File;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.URLDecoder;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Files;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.RowDelta;
import org.apache.iceberg.Schema;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericFileWriterFactory;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.deletes.PositionDelete;
import org.apache.iceberg.encryption.EncryptedFiles;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.CommitStateUnknownException;
import org.apache.iceberg.exceptions.NamespaceNotEmptyException;
import org.apache.iceberg.exceptions.NoSuchNamespaceException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.exceptions.NotFoundException;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.rest.CatalogHandlers;
import org.apache.iceberg.rest.RESTCatalog;
import org.apache.iceberg.rest.RESTCatalogProperties;
import org.apache.iceberg.rest.requests.CreateNamespaceRequest;
import org.apache.iceberg.rest.requests.CreateTableRequest;
import org.apache.iceberg.rest.requests.RegisterTableRequest;
import org.apache.iceberg.rest.requests.RenameTableRequest;
import org.apache.iceberg.rest.requests.UpdateNamespacePropertiesRequest;
import org.apache.iceberg.rest.requests.UpdateTableRequest;
import org.apache.iceberg.rest.responses.ConfigResponse;
import org.apache.iceberg.rest.responses.ErrorResponse;
import org.apache.iceberg.rest.responses.LoadTableResponse;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.DateTimeUtil;

public class PlatformEmulator {
  private static final ObjectMapper JSON = new ObjectMapper();

  /** Reads and writes local paths and file: URIs. */
  public static class LocalFileIO implements FileIO {
    public LocalFileIO() {}

    private static File file(String location) {
      return location.startsWith("file:")
        ? new File(URI.create(location))
        : new File(location);
    }

    @Override
    public InputFile newInputFile(String location) {
      return Files.localInput(file(location));
    }

    @Override
    public OutputFile newOutputFile(String location) {
      File target = file(location);
      target.getParentFile().mkdirs();
      return Files.localOutput(target);
    }

    @Override
    public void deleteFile(String location) {
      try {
        java.nio.file.Files.deleteIfExists(file(location).toPath());
      } catch (IOException error) {
        throw new java.io.UncheckedIOException(error);
      }
    }
  }

  /**
   * Reads and writes abfss:// and wasbs:// locations through an Azure Blob
   * endpoint such as Azurite, authenticated with a SAS token. Reads buffer the
   * whole object and writes upload it on close, which is enough for tests.
   */
  public static class BlobFileIO implements FileIO {
    private static final java.util.regex.Pattern LOCATION =
      java.util.regex.Pattern.compile(
        "^(?:abfss?|wasbs?)://([^@/]+)@[^/]+/(.*)$");
    private final String endpoint;
    private final String sas;
    private final java.net.http.HttpClient http =
      java.net.http.HttpClient.newHttpClient();

    BlobFileIO(String endpoint, String sas) {
      this.endpoint = endpoint.replaceAll("/+$", "");
      this.sas = sas.replaceFirst("^\\?", "");
    }

    private URI uri(String location) {
      var match = LOCATION.matcher(location);
      if (!match.matches()) {
        throw new IllegalArgumentException("Not an Azure location " + location);
      }
      String path = match.group(2).replace(" ", "%20");
      return URI.create(
        endpoint + "/" + match.group(1) + "/" + path + "?" + sas);
    }

    private java.net.http.HttpResponse<byte[]> send(
      java.net.http.HttpRequest.Builder request
    ) {
      try {
        return http.send(
          request.header("x-ms-version", "2024-11-04").build(),
          java.net.http.HttpResponse.BodyHandlers.ofByteArray());
      } catch (IOException error) {
        throw new java.io.UncheckedIOException(error);
      } catch (InterruptedException error) {
        Thread.currentThread().interrupt();
        throw new IllegalStateException(error);
      }
    }

    private byte[] get(String location) {
      var response = send(
        java.net.http.HttpRequest.newBuilder(uri(location)).GET());
      if (response.statusCode() == 404) {
        throw new NotFoundException("Azure object %s not found", location);
      }
      if (response.statusCode() != 200) {
        throw new IllegalStateException(
          "Azure GET " + location + " returned " + response.statusCode());
      }
      return response.body();
    }

    private void put(String location, byte[] bytes, boolean overwrite) {
      var request = java.net.http.HttpRequest.newBuilder(uri(location))
        .header("x-ms-blob-type", "BlockBlob")
        .PUT(java.net.http.HttpRequest.BodyPublishers.ofByteArray(bytes));
      if (!overwrite) {
        request.header("If-None-Match", "*");
      }
      int status = send(request).statusCode();
      if (status == 409 || status == 412) {
        throw new AlreadyExistsException("Azure object exists %s", location);
      }
      if (status != 201) {
        throw new IllegalStateException(
          "Azure PUT " + location + " returned " + status);
      }
    }

    @Override
    public InputFile newInputFile(String location) {
      return new InputFile() {
        private byte[] bytes;

        private byte[] bytes() {
          if (bytes == null) {
            bytes = get(location);
          }
          return bytes;
        }

        @Override
        public long getLength() {
          return bytes().length;
        }

        @Override
        public org.apache.iceberg.io.SeekableInputStream newStream() {
          byte[] data = bytes();
          return new org.apache.iceberg.io.SeekableInputStream() {
            private int position;

            @Override
            public long getPos() {
              return position;
            }

            @Override
            public void seek(long target) {
              position = (int) target;
            }

            @Override
            public int read() {
              return position < data.length ? data[position++] & 0xff : -1;
            }

            @Override
            public int read(byte[] target, int offset, int length) {
              if (position >= data.length) {
                return -1;
              }
              int count = Math.min(length, data.length - position);
              System.arraycopy(data, position, target, offset, count);
              position += count;
              return count;
            }
          };
        }

        @Override
        public String location() {
          return location;
        }

        @Override
        public boolean exists() {
          var response = send(java.net.http.HttpRequest
            .newBuilder(uri(location))
            .method("HEAD", java.net.http.HttpRequest.BodyPublishers.noBody()));
          return response.statusCode() == 200;
        }
      };
    }

    @Override
    public OutputFile newOutputFile(String location) {
      BlobFileIO io = this;
      return new OutputFile() {
        private org.apache.iceberg.io.PositionOutputStream stream(
          boolean overwrite
        ) {
          var buffer = new java.io.ByteArrayOutputStream();
          return new org.apache.iceberg.io.PositionOutputStream() {
            @Override
            public long getPos() {
              return buffer.size();
            }

            @Override
            public void write(int value) {
              buffer.write(value);
            }

            @Override
            public void write(byte[] value, int offset, int length) {
              buffer.write(value, offset, length);
            }

            @Override
            public void close() {
              put(location, buffer.toByteArray(), overwrite);
            }
          };
        }

        @Override
        public org.apache.iceberg.io.PositionOutputStream create() {
          return stream(false);
        }

        @Override
        public org.apache.iceberg.io.PositionOutputStream createOrOverwrite() {
          return stream(true);
        }

        @Override
        public String location() {
          return location;
        }

        @Override
        public InputFile toInputFile() {
          return io.newInputFile(location);
        }
      };
    }

    @Override
    public void deleteFile(String location) {
      int status = send(java.net.http.HttpRequest
        .newBuilder(uri(location)).DELETE()).statusCode();
      if (status != 202 && status != 404) {
        throw new IllegalStateException(
          "Azure DELETE " + location + " returned " + status);
      }
    }
  }

  public static void main(String[] args) throws Exception {
    JsonNode input = JSON.readTree(args.length > 1 ? args[1] : "{}");
    switch (args[0]) {
      case "serve" -> serve(input);
      case "insert" -> insert(input);
      case "delete" -> rewriteRows(input, false);
      case "update" -> rewriteRows(input, true);
      case "add-column" -> addColumn(input);
      case "scan" -> scan(input);
      default -> throw new IllegalArgumentException("Unknown " + args[0]);
    }
  }

  // ---------------------------------------------------------------- server

  // Iceberg's REST mapper is package-private; use it as the catalog does.
  private static final ObjectMapper REST = restMapper();

  private static ObjectMapper restMapper() {
    try {
      var mapper = Class.forName("org.apache.iceberg.rest.RESTObjectMapper")
        .getDeclaredMethod("mapper");
      mapper.setAccessible(true);
      return (ObjectMapper) mapper.invoke(null);
    } catch (ReflectiveOperationException error) {
      throw new IllegalStateException(error);
    }
  }
  private static final Map<String, InMemoryCatalog> CATALOGS =
    new ConcurrentHashMap<>();
  private static String warehouseRoot;
  // Set when the warehouse lives in Azure Blob storage, such as Azurite.
  private static JsonNode azure;

  private static InMemoryCatalog catalog(String prefix) {
    return CATALOGS.computeIfAbsent(prefix, key -> {
      String folder = key.isEmpty()
        ? "default"
        : key.replaceAll("[^A-Za-z0-9._-]", "_");
      var catalog = new InMemoryCatalog();
      catalog.initialize(
        key.isEmpty() ? "default" : key,
        Map.of("warehouse", warehouseRoot + "/" + folder)
      );
      // InMemoryCatalog always creates an InMemoryFileIO; swap in real storage
      // so this catalog and the client share one warehouse.
      try {
        var io = InMemoryCatalog.class.getDeclaredField("io");
        io.setAccessible(true);
        io.set(catalog, azure == null
          ? new LocalFileIO()
          : new BlobFileIO(
            azure.get("endpoint").asText(), azure.get("sas").asText()));
      } catch (ReflectiveOperationException error) {
        throw new IllegalStateException(error);
      }
      return catalog;
    });
  }

  /** Vends the Azure SAS token with each table, as Azure catalogs do. */
  private static LoadTableResponse vend(LoadTableResponse response) {
    if (azure == null) {
      return response;
    }
    String host = azure.get("account").asText() + ".dfs.core.windows.net";
    return LoadTableResponse.builder()
      .withTableMetadata(response.tableMetadata())
      .addAllConfig(response.config())
      .addAllCredentials(response.credentials())
      .addConfig("adls.sas-token." + host, azure.get("sas").asText())
      .build();
  }

  private static void serve(JsonNode input) throws IOException {
    azure = input.hasNonNull("azure") ? input.get("azure") : null;
    warehouseRoot = azure == null
      ? input.get("warehouse").asText()
      : "abfss://" + azure.get("container").asText() + "@"
        + azure.get("account").asText() + ".dfs.core.windows.net/catalog";
    var server = HttpServer.create(
      new InetSocketAddress("127.0.0.1", input.path("port").asInt(0)),
      0
    );
    server.setExecutor(Executors.newFixedThreadPool(16));
    server.createContext("/", exchange -> {
      try {
        route(exchange);
      } catch (Exception error) {
        sendError(exchange, error);
      } finally {
        exchange.close();
      }
    });
    server.start();
    System.out.println("ready " + server.getAddress().getPort());
    System.out.flush();
  }

  private static String decode(String raw) {
    return URLDecoder.decode(raw, StandardCharsets.UTF_8);
  }

  private static Namespace namespace(String raw) {
    return Namespace.of(
      Arrays.stream(raw.split("(?i)%1F"))
        .map(PlatformEmulator::decode)
        .toArray(String[]::new)
    );
  }

  private static Map<String, String> query(String raw) {
    Map<String, String> result = new HashMap<>();
    if (raw == null || raw.isEmpty()) {
      return result;
    }
    for (String pair : raw.split("&")) {
      int split = pair.indexOf('=');
      String key = split < 0 ? pair : pair.substring(0, split);
      String value = split < 0 ? "" : pair.substring(split + 1);
      result.put(decode(key), decode(value));
    }
    return result;
  }

  private static void route(HttpExchange exchange) throws IOException {
    String method = exchange.getRequestMethod();
    URI uri = exchange.getRequestURI();
    Map<String, String> params = query(uri.getRawQuery());
    List<String> parts = new ArrayList<>(
      Arrays.stream(uri.getRawPath().split("/"))
        .filter(part -> !part.isEmpty())
        .toList()
    );
    if (parts.size() < 2 || !parts.get(0).equals("v1")) {
      throw new NotFoundException("No route for %s", uri.getPath());
    }
    if (parts.equals(List.of("v1", "config"))) {
      String warehouse = params.getOrDefault("warehouse", "");
      var config = ConfigResponse.builder();
      if (!warehouse.isEmpty()) {
        config.withOverride("prefix", "catalogs/" + warehouse);
      }
      send(exchange, 200, config.build());
      return;
    }
    int start = 1;
    while (start < parts.size() && !List.of("namespaces", "tables")
        .contains(parts.get(start))) {
      start++;
    }
    String prefix = String.join("/", parts.subList(1, start).stream()
      .map(PlatformEmulator::decode)
      .toList());
    var catalog = catalog(prefix);
    List<String> path = parts.subList(start, parts.size());
    byte[] body = exchange.getRequestBody().readAllBytes();
    routeCatalog(exchange, catalog, method, path, params, body);
  }

  private static void routeCatalog(
    HttpExchange exchange,
    InMemoryCatalog catalog,
    String method,
    List<String> path,
    Map<String, String> params,
    byte[] body
  ) throws IOException {
    String shape = method + " " + String.join("/", path.stream()
      .map(part -> List.of("namespaces", "tables", "properties", "register",
        "rename", "metrics").contains(part) ? part : "*")
      .toList());
    switch (shape) {
      case "GET namespaces" -> {
        String parent = params.getOrDefault("parent", "");
        send(exchange, 200, CatalogHandlers.listNamespaces(
          catalog,
          parent.isEmpty()
            ? Namespace.empty()
            : Namespace.of(parent.split("\u001f"))
        ));
      }
      case "POST namespaces" -> send(exchange, 200,
        CatalogHandlers.createNamespace(
          catalog, REST.readValue(body, CreateNamespaceRequest.class)));
      case "GET namespaces/*" -> send(exchange, 200,
        CatalogHandlers.loadNamespace(catalog, namespace(path.get(1))));
      case "HEAD namespaces/*" -> {
        CatalogHandlers.namespaceExists(catalog, namespace(path.get(1)));
        send(exchange, 204, null);
      }
      case "DELETE namespaces/*" -> {
        CatalogHandlers.dropNamespace(catalog, namespace(path.get(1)));
        send(exchange, 204, null);
      }
      case "POST namespaces/*/properties" -> send(exchange, 200,
        CatalogHandlers.updateNamespaceProperties(
          catalog,
          namespace(path.get(1)),
          REST.readValue(body, UpdateNamespacePropertiesRequest.class)));
      case "GET namespaces/*/tables" -> {
        var ns = namespace(path.get(1));
        String token = params.get("pageToken");
        send(exchange, 200, token == null
          ? CatalogHandlers.listTables(catalog, ns)
          : CatalogHandlers.listTables(catalog, ns, token,
            params.getOrDefault("pageSize", "100")));
      }
      case "POST namespaces/*/tables" -> {
        var request = REST.readValue(body, CreateTableRequest.class);
        var ns = namespace(path.get(1));
        send(exchange, 200, vend(request.stageCreate()
          ? CatalogHandlers.stageTableCreate(catalog, ns, request)
          : CatalogHandlers.createTable(catalog, ns, request)));
      }
      case "POST namespaces/*/register" -> send(exchange, 200,
        vend(CatalogHandlers.registerTable(
          catalog,
          namespace(path.get(1)),
          REST.readValue(body, RegisterTableRequest.class))));
      case "GET namespaces/*/tables/*" -> send(exchange, 200,
        vend(CatalogHandlers.loadTable(
          catalog,
          table(path),
          RESTCatalogProperties.SnapshotMode.ALL)));
      case "HEAD namespaces/*/tables/*" -> {
        CatalogHandlers.tableExists(catalog, table(path));
        send(exchange, 204, null);
      }
      case "POST namespaces/*/tables/*" -> send(exchange, 200,
        vend(CatalogHandlers.updateTable(
          catalog,
          table(path),
          REST.readValue(body, UpdateTableRequest.class))));
      case "DELETE namespaces/*/tables/*" -> {
        if (Boolean.parseBoolean(params.get("purgeRequested"))) {
          CatalogHandlers.purgeTable(catalog, table(path));
        } else {
          CatalogHandlers.dropTable(catalog, table(path));
        }
        send(exchange, 204, null);
      }
      case "POST namespaces/*/tables/*/metrics" -> send(exchange, 204, null);
      case "POST tables/rename" -> {
        CatalogHandlers.renameTable(
          catalog, REST.readValue(body, RenameTableRequest.class));
        send(exchange, 204, null);
      }
      default -> throw new NotFoundException("No route for %s", shape);
    }
  }

  private static TableIdentifier table(List<String> path) {
    return TableIdentifier.of(namespace(path.get(1)), decode(path.get(3)));
  }

  private static void send(HttpExchange exchange, int status, Object body)
      throws IOException {
    if (body == null) {
      exchange.sendResponseHeaders(status, -1);
      return;
    }
    byte[] bytes = REST.writeValueAsBytes(body);
    exchange.getResponseHeaders().set("content-type", "application/json");
    exchange.sendResponseHeaders(status, bytes.length);
    try (OutputStream out = exchange.getResponseBody()) {
      out.write(bytes);
    }
  }

  private static int status(Exception error) {
    if (error instanceof NoSuchNamespaceException
        || error instanceof NoSuchTableException
        || error instanceof NotFoundException) {
      return 404;
    }
    if (error instanceof AlreadyExistsException
        || error instanceof CommitFailedException
        || error instanceof NamespaceNotEmptyException) {
      return 409;
    }
    if (error instanceof IllegalArgumentException
        || error instanceof ValidationException
        || error instanceof UnsupportedOperationException) {
      return 400;
    }
    if (error instanceof CommitStateUnknownException) {
      return 500;
    }
    return 500;
  }

  private static void sendError(HttpExchange exchange, Exception error) {
    int code = status(error);
    if (code == 500) {
      error.printStackTrace();
    }
    try {
      send(exchange, code, ErrorResponse.builder()
        .responseCode(code)
        .withType(error.getClass().getSimpleName())
        .withMessage(String.valueOf(error.getMessage()))
        .build());
    } catch (IOException ignored) {
      // The client has gone away.
    }
  }

  // ---------------------------------------------------------------- engine

  private static RESTCatalog client(JsonNode input) {
    var catalog = new RESTCatalog();
    Map<String, String> properties = new HashMap<>();
    properties.put("uri", input.get("uri").asText());
    properties.put("io-impl", LocalFileIO.class.getName());
    if (input.hasNonNull("warehouse")) {
      properties.put("warehouse", input.get("warehouse").asText());
    }
    catalog.initialize("engine", properties);
    return catalog;
  }

  private static Table load(JsonNode input) {
    List<String> levels = new ArrayList<>();
    input.get("namespace").forEach(level -> levels.add(level.asText()));
    return client(input).loadTable(TableIdentifier.of(
      Namespace.of(levels.toArray(String[]::new)),
      input.get("table").asText()
    ));
  }

  private static Object javaValue(Type type, JsonNode value) {
    if (value == null || value.isNull()) {
      return null;
    }
    return switch (type.typeId()) {
      case LONG -> Long.parseLong(value.asText());
      case INTEGER -> Integer.parseInt(value.asText());
      case DOUBLE -> value.asDouble();
      case FLOAT -> (float) value.asDouble();
      case BOOLEAN -> value.asBoolean();
      case STRING -> value.asText();
      case DATE -> LocalDate.ofEpochDay(value.asLong());
      case TIMESTAMP -> ((Types.TimestampType) type).shouldAdjustToUTC()
        ? DateTimeUtil.timestamptzFromMicros(Long.parseLong(value.asText()))
        : DateTimeUtil.timestampFromMicros(Long.parseLong(value.asText()));
      default -> throw new IllegalArgumentException("Unsupported " + type);
    };
  }

  private static Record record(Schema schema, JsonNode row) {
    Record record = GenericRecord.create(schema);
    for (Types.NestedField field : schema.columns()) {
      record.setField(
        field.name(), javaValue(field.type(), row.get(field.name())));
    }
    return record;
  }

  private static DataFile writeRows(Table table, List<Record> rows)
      throws IOException {
    PartitionSpec spec = table.spec();
    if (!spec.isUnpartitioned()) {
      throw new IllegalArgumentException("Engine writes are unpartitioned");
    }
    var factory = new GenericFileWriterFactory.Builder(table)
      .dataFileFormat(FileFormat.PARQUET)
      .build();
    String location = table.locationProvider().newDataLocation(
      FileFormat.PARQUET.addExtension("engine-" + UUID.randomUUID()));
    var writer = factory.newDataWriter(
      EncryptedFiles.plainAsEncryptedOutput(table.io().newOutputFile(location)),
      spec,
      null
    );
    try (writer) {
      rows.forEach(writer::write);
    }
    return writer.toDataFile();
  }

  private static void insert(JsonNode input) throws IOException {
    Table table = load(input);
    List<Record> rows = new ArrayList<>();
    input.get("rows").forEach(row -> rows.add(record(table.schema(), row)));
    table.newAppend().appendFile(writeRows(table, rows)).commit();
    System.out.println("{}");
  }

  private static Expression expression(Schema schema, JsonNode where) {
    String op = where.get("op").asText();
    if (op.equals("and")) {
      Expression result = Expressions.alwaysTrue();
      for (JsonNode child : where.get("predicates")) {
        result = Expressions.and(result, expression(schema, child));
      }
      return result;
    }
    String name = where.get("column").asText();
    Type type = schema.findField(name).type();
    Object value = type.typeId() == Type.TypeID.TIMESTAMP
      ? Long.parseLong(where.get("value").asText())
      : javaValue(type, where.get("value"));
    return switch (op) {
      case "eq" -> Expressions.equal(name, value);
      case "lt" -> Expressions.lessThan(name, value);
      case "lte" -> Expressions.lessThanOrEqual(name, value);
      case "gt" -> Expressions.greaterThan(name, value);
      case "gte" -> Expressions.greaterThanOrEqual(name, value);
      default -> throw new IllegalArgumentException("Unsupported " + op);
    };
  }

  /**
   * Merge-on-read DELETE or UPDATE: writes position deletes for the matching
   * rows and, for an UPDATE, the changed rows, in one row delta.
   */
  private static void rewriteRows(JsonNode input, boolean update)
      throws IOException {
    Table table = load(input);
    Schema schema = table.schema();
    var evaluator = new org.apache.iceberg.expressions.Evaluator(
      schema.asStruct(), expression(schema, input.get("where")));
    RowDelta delta = table.newRowDelta()
      .validateFromSnapshot(table.currentSnapshot().snapshotId());
    List<Record> changed = new ArrayList<>();
    var deletes = new GenericFileWriterFactory.Builder(table)
      .deleteFileFormat(FileFormat.PARQUET)
      .build();
    try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
      for (FileScanTask task : tasks) {
        List<Long> positions = new ArrayList<>();
        try (CloseableIterable<Record> rows = Parquet
            .read(table.io().newInputFile(task.file().location()))
            .project(schema)
            .createReaderFunc(type ->
              GenericParquetReaders.buildReader(schema, type))
            .build()) {
          long position = 0;
          for (Record row : rows) {
            if (evaluator.eval(row)) {
              positions.add(position);
              if (update) {
                Record copy = row.copy();
                input.get("set").properties().forEach(entry -> copy.setField(
                  entry.getKey(),
                  javaValue(schema.findField(entry.getKey()).type(),
                    entry.getValue())));
                changed.add(copy);
              }
            }
            position++;
          }
        }
        if (positions.isEmpty()) {
          continue;
        }
        String location = table.locationProvider().newDataLocation(
          task.spec(),
          task.file().partition(),
          FileFormat.PARQUET.addExtension(
            "engine-delete-" + UUID.randomUUID())
        );
        var writer = deletes.newPositionDeleteWriter(
          EncryptedFiles.plainAsEncryptedOutput(
            table.io().newOutputFile(location)),
          task.spec(),
          task.file().partition()
        );
        try (writer) {
          for (long position : positions) {
            writer.write(PositionDelete.<Record>create()
              .set(task.file().location(), position));
          }
        }
        delta.addDeletes(writer.toDeleteFile());
      }
    }
    if (update && !changed.isEmpty()) {
      delta.addRows(writeRows(table, changed));
    }
    delta.commit();
    System.out.println("{}");
  }

  private static void addColumn(JsonNode input) {
    Table table = load(input);
    table.updateSchema()
      .addColumn(
        input.get("name").asText(),
        Types.fromPrimitiveString(input.get("type").asText()))
      .commit();
    System.out.println("{}");
  }

  private static void scan(JsonNode input) throws IOException {
    Table table = load(input);
    var scan = IcebergGenerics.read(table);
    if (input.hasNonNull("where")) {
      scan = scan.where(expression(table.schema(), input.get("where")));
    }
    if (input.hasNonNull("snapshotId")) {
      scan = scan.useSnapshot(
        Long.parseLong(input.get("snapshotId").asText()));
    }
    ArrayNode output = JSON.createArrayNode();
    try (CloseableIterable<Record> rows = scan.build()) {
      for (Record row : rows) {
        ObjectNode item = output.addObject();
        for (Types.NestedField field : table.schema().columns()) {
          Object value = row.getField(field.name());
          if (value == null) {
            item.putNull(field.name());
          } else if (value instanceof Long number) {
            item.put(field.name(), number.toString());
          } else if (value instanceof OffsetDateTime time) {
            item.put(field.name(),
              String.valueOf(DateTimeUtil.microsFromTimestamptz(time)));
          } else if (value instanceof LocalDate date) {
            item.put(field.name(), date.toEpochDay());
          } else if (value instanceof ByteBuffer bytes) {
            item.put(field.name(), HexFormat.of().formatHex(bytes.array()));
          } else {
            item.putPOJO(field.name(), value);
          }
        }
      }
    }
    System.out.println(JSON.writeValueAsString(output));
  }
}
