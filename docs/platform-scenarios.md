# Platform scenarios

[Project overview](../README.md) · [Quick start](../README.md#quickstart) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

These tests check that this library and other engines can read each other's
Iceberg tables. The tests are in `interop/platforms/`. Before you run a group,
set the environment variables listed for it.

```sh
npm run test:platforms
```

The script builds the package first. Each test uses a unique table name and
removes its table when it finishes. If a test stops before cleanup, remove any
remaining table whose name starts with `iceberg_ts_`.

On this page

- [DuckDB](#duckdb-k1k6)
- [ClickHouse](#clickhouse-c1c5)
- [AWS](#aws-a1a5)
- [Databricks](#databricks-d1d5)
- [GCP](#gcp-g1g5)
- [Azure](#azure-z1z5)
- [Emulated cloud scenarios](#emulated-cloud-scenarios)
- [Emulated Azure scenarios](#emulated-azure-scenarios)

## DuckDB (K1–K6)

Set `ICEBERG_DUCKDB_BIN` to a DuckDB 1.4+ CLI. The first run installs the
`iceberg` extension, so it needs network access.

- **K1**. DuckDB reads back long, string, decimal, double, date, timestamptz,
  boolean, and binary values exactly. This includes a long above 2^53 and a
  negative date.
- **K2**. DuckDB applies v2 position delete files written by
  `deletePositions()`.
- **K3**. Each metadata version file pins its own snapshot when DuckDB opens
  it.
- **K4**. After a column rename and a partition spec change, DuckDB resolves
  old and new files by field ID.
- **K5**. A zstd Parquet file with five row groups written by DuckDB decodes
  exactly here through a name mapping.
- **K6**. DuckDB 2.0.1 and this library agree on which rows remain after v2
  equality and position deletes across a partition spec change. The original
  Parquet file comes from DuckDB.

## ClickHouse (C1–C5)

Set `ICEBERG_CLICKHOUSE_BIN` to a `clickhouse` or `clickhouse-local` binary,
version 25.4 or later. Scenarios run directly in `clickhouse local`.

- **C1**. Counts, sums and exact 64-bit values match through `icebergLocal`.
- **C2**. Filters on identity and day partitions return the same rows as this
  library's scan.
- **C3**. ClickHouse applies v2 position deletes.
- **C4**. Renamed and added columns resolve by field ID.
- **C5**. Parquet and LZ4-compressed ORC files written by ClickHouse decode
  exactly here.

## AWS (A1–A5)

Uses the default AWS credential chain. The principal needs Glue, Lake
Formation, S3 and Athena permissions on the sandbox database and bucket.

- `ICEBERG_AWS_TEST_REGION`. Opens the suite.
- `ICEBERG_AWS_TEST_GLUE_WAREHOUSE`. The Glue catalog ID, usually the account
  ID.
- `ICEBERG_AWS_TEST_NAMESPACE`. A Glue database for temporary tables.
- `ICEBERG_AWS_TEST_LOCATION`. An `s3://` prefix for table data.
- `ICEBERG_AWS_TEST_ATHENA_WORKGROUP` and `_ATHENA_OUTPUT`. Optional. The
  workgroup defaults to `primary`. Supply an output location here or configure
  it in the workgroup.
- `ICEBERG_AWS_TEST_S3TABLES_WAREHOUSE` and `_S3TABLES_NAMESPACE`. Optional.
  Use a federated warehouse such as `123456789012:s3tablescatalog/bucket`.

Scenarios:

- **A1**. Athena filters a partitioned table written through Glue and returns
  an exact long above 2^53.
- **A2**. Rows inserted by Athena are visible to scans here.
- **A3**. Athena merge-on-read deletes are applied by scans here.
- **A4**. A table in S3 Tables, reached through Glue federation, can be
  created, appended, listed and scanned.
- **A5**. Two clients append at the same time. Both commits land, history
  stays linear, and Athena counts every row.

## Databricks (D1–D5)

Uses the Unity Catalog Iceberg REST endpoint and a Databricks SQL warehouse.
The token's principal needs `EXTERNAL USE SCHEMA` on the schema and
permission to create tables in it.

- `ICEBERG_DATABRICKS_TEST_SQL_WAREHOUSE`. The SQL warehouse ID. Opens the
  suite.
- `ICEBERG_DATABRICKS_TEST_URL`. The workspace URL.
- `ICEBERG_DATABRICKS_TEST_TOKEN`. A personal access or OAuth token.
- `ICEBERG_DATABRICKS_TEST_WAREHOUSE`. The Unity Catalog catalog name.
- `ICEBERG_DATABRICKS_TEST_NAMESPACE`. A schema for temporary tables.
- `ICEBERG_DATABRICKS_TEST_STORAGE`. Optional. `s3` (default), `azure` or
  `gcs`, matching the workspace cloud.

Scenarios:

- **D1**. Databricks SQL reads exact longs written through Unity Catalog.
- **D2**. Rows inserted by Databricks SQL are visible to scans here.
- **D3**. Databricks SQL deletes are applied by scans here.
- **D4**. A column added by Databricks SQL reads as null for older rows.
- **D5**. After a Databricks `UPDATE`, the current snapshot and the snapshot
  before it both read correctly here.

## GCP (G1–G5)

Uses the BigLake metastore Iceberg REST catalog, GCS and BigQuery.

- `ICEBERG_GCP_TEST_WAREHOUSE`. A `gs://` warehouse. Opens the suite.
- `ICEBERG_GCP_TEST_TOKEN`. An OAuth access token, for example from
  `gcloud auth print-access-token`.
- `ICEBERG_GCP_TEST_PROJECT`. The billing project.
- `ICEBERG_GCP_TEST_NAMESPACE`. A namespace for temporary tables.
- `ICEBERG_GCP_TEST_BIGQUERY_TABLE`. Optional. A template for the BigQuery
  table name. The default is `{project}.{catalog}.{namespace}.{table}`, where
  `{catalog}` is the warehouse bucket. Adjust it if your BigQuery setup names
  BigLake tables differently.
- `ICEBERG_GCP_TEST_BIGQUERY_LOCATION`. Optional. The BigQuery job location.

Scenarios:

- **G1**. BigQuery reads exact longs written through BigLake.
- **G2**. Day partitions filter the same rows in BigQuery and here.
- **G3**. A column added here reads as null for older rows, both here and in
  BigQuery.
- **G4**. Over 8 MiB of data uploads to GCS with vended credentials and reads
  back, including a point lookup.
- **G5**. REST expiration requires an atomic catalog guard. Snapshot history
  stays readable and the current snapshot stays complete here and in BigQuery.

## Azure (Z1–Z5)

Uses ADLS Gen2 directly through a local SQLite catalog. A REST catalog hosted
on Azure is optional, for example Polaris, Lakekeeper or another
catalog that vends ADLS SAS tokens.

- `ICEBERG_AZURE_TEST_ACCOUNT`. The storage account name. Opens the suite.
- `ICEBERG_AZURE_TEST_CONTAINER`. A container with hierarchical namespace.
- `ICEBERG_AZURE_TEST_SAS`. A SAS token with read, write, delete and list.
- `ICEBERG_AZURE_TEST_PREFIX`. Optional. The path for temporary warehouses.
- `ICEBERG_AZURE_TEST_CONNECTION_STRING`. Optional. Enables Z4 and Z5.
- `ICEBERG_AZURE_TEST_CATALOG_URL`, `_CATALOG_WAREHOUSE`, `_CATALOG_TOKEN`
  and `_CATALOG_NAMESPACE`. Optional. Enables Z3.

Scenarios:

- **Z1**. A SQLite catalog commits a table to ADLS Gen2, and a fresh catalog
  reopens it at the same snapshot.
- **Z2**. A data file spread over many 1 MiB blocks reads back, including a
  filtered point lookup.
- **Z3**. An Azure-hosted REST catalog vends ADLS credentials, with local file
  access turned off.
- **Z4**. DuckDB reads a table written here to ADLS Gen2.
- **Z5**. ClickHouse reads the same kind of table through `icebergAzure`.

## Emulated cloud scenarios

`emulated.test.mjs` runs A1–A5, D1–D5, and G1–G5 locally. It
uses an Iceberg Java 1.12 REST catalog in place of Glue, Unity Catalog, and
BigLake. Iceberg Java performs the inserts, merge-on-read deletes, updates,
schema changes, and reads used by Athena, Databricks SQL, and BigQuery. A4
checks that a Glue-style federated warehouse chooses its own catalog prefix.

These checks use the local file system. Run the cloud scenarios above to
check S3 and GCS protocols, IAM, Lake Formation, and credential vending.

## Emulated Azure scenarios

`npm run test:platforms:azurite` runs the Azure suite with an emulated Blob
endpoint. Set `ICEBERG_AZURITE_BLOB` to Azurite's `dist/src/blob/main.js`.
The launcher starts Azurite with a
throwaway account key, creates a container, and signs an account SAS. When
the Java harness classpath exists, it also starts the Java REST emulator with
its warehouse in Azurite. That catalog vends the SAS for Z3.
[Azurite](https://github.com/Azure/Azurite)

Z1 and Z2 use Azurite directly. Z3 uses the Java REST fixture and Z5 uses
ClickHouse when those dependencies are available. Run Z4 against ADLS Gen2
to verify DuckDB's `abfss://` reads and the DFS endpoint.

Build the Java classpath for Z3 from the source checkout.

```sh
cd interop && mvn -q dependency:build-classpath \
  -Dmdep.outputFile=target/classpath.txt
```

## Notes

- The DuckDB, ClickHouse, and emulated scenarios use DuckDB 2.0.1,
  ClickHouse 26.9.40.9, Iceberg Java 1.12.0, and Azurite 3.38.0. Adjust SQL
  queries and cloud permissions to match your engine and account.
- DuckDB 2 switches to a JSON agent mode when `AI_AGENT` or `CLAUDECODE` is
  set. The helper clears both for the DuckDB process.
- The helper passes secrets to the DuckDB and ClickHouse CLIs through stdin,
  keeping them out of command arguments and redacting them from error messages.
- Cloud scenarios create real resources and can incur charges.
