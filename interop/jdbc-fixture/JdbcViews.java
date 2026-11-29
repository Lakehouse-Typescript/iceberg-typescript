import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.Schema;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.jdbc.JdbcCatalog;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.view.SQLViewRepresentation;
import org.apache.iceberg.view.ViewBuilder;
import org.apache.iceberg.view.ViewHistoryEntry;
import org.apache.iceberg.view.ViewVersion;

public class JdbcViews {

  private static final Namespace NAMESPACE = Namespace.of("shared", "views");
  private static final TableIdentifier TYPESCRIPT = TableIdentifier.of(
    NAMESPACE,
    "typescript_view"
  );
  private static final TableIdentifier JAVA = TableIdentifier.of(
    NAMESPACE,
    "java_view"
  );
  private static final TableIdentifier RENAMED = TableIdentifier.of(
    NAMESPACE,
    "renamed_view"
  );
  private static final Schema SCHEMA = new Schema(
    Types.NestedField.required(1, "id", Types.IntegerType.get())
  );

  public static void main(String[] args) throws Exception {
    try (var catalog = new JdbcCatalog()) {
      catalog.setConf(new Configuration());
      var properties = new HashMap<>(
        Map.of(
          "uri",
          args[0],
          "warehouse",
          args[1],
          "jdbc.schema-version",
          "V1"
        )
      );
      if (args[0].startsWith("jdbc:postgresql:")) {
        String user = System.getenv("ICEBERG_TEST_JDBC_USER");
        String password = System.getenv("ICEBERG_TEST_JDBC_PASSWORD");
        if (user != null) properties.put("jdbc.user", user);
        if (password != null) properties.put("jdbc.password", password);
      }
      catalog.initialize(args[3], properties);
      if ("replace".equals(args[2])) {
        assertSql(
          catalog.loadView(TYPESCRIPT).currentVersion(),
          "SELECT 1 AS id"
        );
        var view = builder(catalog, TYPESCRIPT, "SELECT 2 AS id").replace();
        assertSql(view.currentVersion(), "SELECT 2 AS id");
        assertSql(
          builder(catalog, JAVA, "SELECT 10 AS id").create().currentVersion(),
          "SELECT 10 AS id"
        );
      } else {
        var first = catalog.loadView(TYPESCRIPT);
        assertSql(first.currentVersion(), "SELECT 1 AS id");
        assertSql(first.version(3), "SELECT 3 AS id");
        var history = first
          .history()
          .stream()
          .map(ViewHistoryEntry::versionId)
          .toList();
        if (
          !history.equals(List.of(1, 2, 3, 1))
        ) throw new IllegalStateException("Unexpected history " + history);
        var renamed = catalog.loadView(RENAMED);
        assertSql(renamed.currentVersion(), "SELECT 11 AS id");
        if (
          !catalog.listViews(NAMESPACE).contains(RENAMED) ||
          catalog.viewExists(JAVA)
        ) {
          throw new IllegalStateException(
            "View rename was not visible to Java"
          );
        }
      }
    }
  }

  private static ViewBuilder builder(
    JdbcCatalog catalog,
    TableIdentifier id,
    String sql
  ) {
    return catalog
      .buildView(id)
      .withSchema(SCHEMA)
      .withDefaultNamespace(NAMESPACE)
      .withQuery("spark", sql)
      .withQuery("trino", sql);
  }

  private static void assertSql(ViewVersion version, String sql) {
    if (version == null) throw new IllegalStateException(
      "Missing view version"
    );
    var representations = version
      .representations()
      .stream()
      .filter(SQLViewRepresentation.class::isInstance)
      .map(SQLViewRepresentation.class::cast)
      .map(SQLViewRepresentation::sql)
      .toList();
    if (
      !representations.equals(List.of(sql, sql))
    ) throw new IllegalStateException("Unexpected SQL " + representations);
  }
}
