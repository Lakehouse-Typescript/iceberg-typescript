# Development

[Project overview](../README.md) · [Quick start](../README.md#quickstart) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

In your local copy of the repository, run these commands in order.

1. `npm ci` installs dependencies.
2. `npm run build` compiles the library.
3. `npm test` runs the Node.js suite.

On this page

- [Find code in the repo](#source-layout)
- [Follow a scan](#scan-path)
- [Follow a commit](#commit-path)
- [Generate the API reference](#api-reference)
- [Run checks](#verification)
- [Build release archives](#release-archives)
- [Run interoperability checks](#interoperability-fixtures)

## Source layout

Paths in this section are relative to the repository root. Start at
`src/index.ts` for the server or `src/web/index.ts` for the web build. Both
use the same scan and commit code. `scripts/build-web.mjs` bundles the web
adapters. The output paths are in `package.json`.

- **Table handles and metadata**. `src/table/` owns table access and
  snapshot operations. `src/metadata/table-metadata.ts` validates metadata.
- **Table evolution**. `src/table-evolution/` handles format upgrades and
  partition changes. `src/function-metadata/` reads and versions SQL function
  definitions. `src/derived-file-metrics/` computes and uses file statistics
  for derived fields.
- **Manifests**. `src/manifests/snapshot-manifests.ts` selects the layout
  recorded by the snapshot. The codecs live in `src/manifests/avro/`,
  `src/manifests/v4/`, and `src/manifests/compat/java-preview.ts`.
- **Scans**. Start at `src/scan/index.ts`. File planning and task grouping
  live in `src/scan/planning/`. The task group planner splits files into
  ranges and groups those ranges for processing. `src/io/read/data-file.ts`
  reads files for scans, overlays, and write preparation.
- **Writes**. `src/write/snapshot/prepare.ts` builds snapshot metadata.
  `src/commit/` handles retries and outcomes. The catalogs and
  `src/table/local/metadata.ts` supply their own publishers.
- **Codecs and storage**. Start at `src/parquet/`, `src/avro/`, or
  `src/orc/`. The storage interface lives in `src/io/files/file-io.ts`.
- **Catalogs**. `src/catalog/sql/` contains SQLite and PostgreSQL.
  `src/catalog/rest/catalog.ts` is the REST entry point.

Keep format-version checks with the metadata or manifest code that owns the
format rule. For historical reads, use the snapshot layout and the manifest's
own format information. For new snapshots, use the table version and its
configured manifest layout.

## Naming

- Use kebab-case for source, test, and script paths. Let the directory supply
  the domain and the filename describe the module, as in
  `test/v4/manifests.test.mjs` and `write/snapshot/prepare-manifest-list.ts`.
- Use camelCase for bindings, functions, and TypeScript model members.
  Use PascalCase for types, classes, and constructor bindings. Use
  UPPER_SNAKE_CASE for fixed constants. Write `snapshotId`, `tableUuid`,
  and `catalogUrl`. Use `FileIO` and `scanIO` for file I/O.
- Use Iceberg specification terms for serialized fields and Java API terms
  for TypeScript models. Keep JSON, Avro, Parquet, SQL, and SDK field names
  at their boundaries. Alias destructured fields when moving into local code,
  as in `const { metadata_location: metadataLocation } = row`.
- Qualify names when a scope has distinct concepts. Manifest entries use
  `dataSequenceNumber` and `fileSequenceNumber`. Snapshots and manifest
  files use `sequenceNumber`. Use a `Count` suffix to distinguish a count
  from a collection of files or rows.

`npm run lint:names` checks paths, bindings, functions, types, and class
members. Prefix intentionally unused bindings with an underscore. Runtime
shims use the names of the APIs they implement.

### Manifest fields

Use `ManifestEntry.dataSequenceNumber` for a data file's sequence number
and `ManifestFile.partitionSpecId` for the partition spec. File and row
totals use the suffix `Count`, as in `addedFilesCount` and `deletedRowsCount`.

## Scan path

1. Choose the result you need. Rows, column batches, Arrow, and exact counts
   all use the same scan engine.
2. The planner selects a snapshot and reads its manifests. It uses partition
   values and metrics to skip files, then attaches applicable deletes.
   Server-planned REST tasks use the same engine.
3. Task preparation selects the fields needed for output, filtering, deletes,
   and lineage. The file reader can prune ranges or apply supported predicates
   during decoding.
4. Before returning results, the scan applies the remaining deletes, filters,
   catalog read rules, and row limit. Depending on the task and output, you
   get a count from metadata, a column batch, a row batch, or one row at a time.

Row positions always refer to the original data file, including during range
reads. Closing a scan cancels pending reads on storage that honors the abort
signal. Keep scan caches bounded and keep table metadata and cached bytes
separate from the values callers receive.

## Commit path

1. The write prepares data or delete files and describes the change as a
   `PreparedChange`. Snapshot code writes the manifests and builds the next
   metadata state.
2. A directory-backed table claims its next metadata version with an atomic
   hard link. SQLite and PostgreSQL publish through a catalog pointer. REST
   sends requirements and updates to the catalog.
3. Where the operation supports retrying, refresh and revalidate the metadata
   after a confirmed conflict before reusing staged files. When the publisher
   confirms that a commit remains unpublished, it can clean up files from that
   attempt. Keep staged files available while checking the outcome so a
   published snapshot can still use them.

Write preparation takes table metadata and a file I/O adapter so that
directory-backed, SQL, and REST tables can share the same logic. Published table
handles remain bound to their metadata version.

## REST path

- `src/catalog/rest/transport/transport.ts` handles auth, timeouts, and replay.
- `src/catalog/rest/table-access.ts` validates responses and
  selects storage access.
- `src/catalog/rest/scan/table-scan.ts` selects planning and applies read rules.
- `src/catalog/rest/transaction/publisher.ts` publishes staged changes
  and checks commit outcomes when the response is inconclusive.

## API reference

Browse the [hosted API reference][api-reference].
To build a local copy, run `npm run docs:api` and open `api-docs/index.html`.
The searchable reference follows the package's export map and includes
function signatures, class methods, and exported types. CI retains the HTML
as the `api-reference` artifact.

## Verification

Pick the check that fits your change and run it from the repository root.
Node.js, Bun, and Deno find the feature suites under the test directory.

- **`npm run ci`**. Run the fast local gate after `npm ci` in a temporary
  source copy with its own build output. Lint runs alongside a single
  compiler pass that checks types and builds the library. CI then runs public
  type checks and the full Node.js unit suite concurrently. Each command
  prints its elapsed time. Use `npm run ci -- fast` to build in the checkout.
- **`npm run ci -- workflows`**. Validate the GitHub Actions workflow on
  Linux or use an installed `actionlint` on your platform.
- **`npm run ci -- release`**. Build both npm archives and the source maps,
  write `SHA256SUMS`, then verify the archives in fresh Node.js projects.
  Use `npm run ci -- package bun release` or replace `bun` with `deno` to
  check the same archives across runtimes.
- **`npm test`**. Build the library, check public types, and run Node.js tests.
- **`npm run test:coverage`**. Run the consolidated Node.js suite and generate
  text and HTML coverage reports in `coverage/`.
- **`npm run lint`**. Check source and the 80-character line limit.
- **`npm run test:package`**. Install both packages in fresh projects. Check
  package sizes, types, the README quickstart, and table round trips. Add S3
  and Arrow peers for feature tests. Pass `-- bun` or `-- deno` to run consumers
  with that runtime. The Bun job installs with Bun and runs the
  [Bun quickstart](bun.md), including SQLite commits in Bun and Node.js.
- **`npm run test:web`**. Check REST commits and scans in Chromium with HTTP
  storage and local workerd with R2, plus Parquet codec compatibility with the
  server build. [Browser test setup](#web-checks)
- **`npm run test:verification`**. Reference tables, types, and transforms from
  the pinned
  [Iceberg Verification fixtures].
  Set `ICEBERG_VERIFICATION_DIR` to use a local checkout.
- **`npm run test:catalogs`**. REST scans and appends against Polaris,
  Lakekeeper, Nessie, and Gravitino.
- **`npm run test:catalogs:cloud`**. Opt-in sandbox tests for AWS Glue,
  federated S3 Tables, BigLake, Fabric OneLake, and Databricks Unity Catalog.
- **`npm run test:cloud-wire`**. Runs the three cloud quickstarts
  against local REST and object storage protocol fixtures.
- **`npm run test:engines`**. Runs the ClickHouse and DuckDB Iceberg
  quickstarts with pinned SQL engines and Lakekeeper.
- **`npm run test:platforms`**. Opt-in scenarios across AWS,
  Databricks, Azure, GCP, ClickHouse, and DuckDB.
  [Platform scenarios](platform-scenarios.md)
- **`npm run test:java`**. Check table exchange with Iceberg Java using Maven
  and JDK 17 or 21.
- **`npm run build && bash scripts/test-native-v4.sh`**. Check native v4 table
  exchange with a pinned Iceberg Java revision using JDK 21. Pass a
  checkout at the pinned revision to reuse it locally.

Run `npm run lint:lines` to check the 80-character line limit in code, docs,
configuration, and workflows. Literal test titles can run past 80 characters
so they can stay on one line. The npm lockfile and Go checksum file are
exempt. Both lint checks exclude checked-in test data and dedicated
helpers such as storage mocks and Java fixtures.

Oxlint checks syntax, imports, and readability in JavaScript and TypeScript.
In `src`, keep nesting within 4 levels, cyclomatic complexity within 25,
functions within 120 lines, and files within 500 lines. Function and file
sizes count the lines of code. Run `npm run lint:types` for the
project-specific TypeScript rules.

CI reports source, type, workflow, and package lint findings as warnings.
Builds, public type checks, tests, and archive verification remain required.
Run `npm run lint` and `npm run lint:types` locally to see the warnings.
`npm run lint:folders` flags folders with more than 25 files in Oxlint's
file list. Group related files by responsibility when a folder grows.
For more than 50 code warnings, the summary shows one example per rule and
the total for that rule. Run `npm run lint:code` to see every location.

Pull request CI runs the Node.js unit suite in two shards. Node.js coverage
runs in four shards and the job merges the results. CI also checks Java,
reference fixtures, and external REST catalogs. It installs the package in
Node.js, Bun, Deno, Chromium, and workerd.

The `Required checks` job combines the four parallel Java shards with the
other jobs. Use `ICEBERG_JAVA_TEST_SHARD=1/4 npm run ci -- java` to run one
Java shard locally.

Scheduled, manual, and version-tag runs check Node.js 26 and package
consumers on macOS and Windows. They also check Java REST, Spark, storage
emulators, and Java table exchange on Bun and Deno.

Use `npm run ci -- bun` and `npm run ci -- deno` with those runtimes on
`PATH`. Use `npm run ci -- deno-permissions` to check execution under scoped
filesystem permissions. Set `ICEBERG_POSTGRES_TEST_URL` to include the
PostgreSQL-backed unit cases.

To run the unit suite against an existing build, use
`bun test --parallel=4 --timeout=60000 ./test` or
`deno test -A --node-modules-dir=manual --no-check --no-lock ./test`.
The suites spawn local database or HTTP fixtures and write temporary tables.

### Web checks

Run `npm run build:web` to write browser bundles under `dist/web/` and Worker
bundles under `dist/worker/`. Package conditions select the matching bundle;
the package build includes the module and its TypeScript declarations.

Run `npx playwright-core install chromium` and `npm run test:web` to verify the
web entry in Chromium and local workerd. Set `ICEBERG_CHROMIUM` to test with an
existing Chromium executable.
Use `npm run ci -- web release` to test the checked npm archive directly.
The suite runs both web quickstarts against one authenticated REST fixture.
A Worker writes to local R2 and a browser reads the committed row over
cross-origin byte ranges.

Run `npm run analyze:web` to report the browser bundle's gzip size, contributing
packages, and duplicate package installations. Package contributions use
esbuild's output sizes before the final minification pass.

The December 2026 local build measured 563,284 gzip bytes against a 565,000-byte
budget. Its retained package graph had one copy of each dependency. Brotli and
Pako supplied the largest third-party contributions at 89,540 and 43,343 bytes
before final minification.

The [hosted Worker workflow](../.github/workflows/hosted-worker-interop.yml)
can also run against Cloudflare on demand. Configure the
`iceberg-cloudflare-interop` environment with `CLOUDFLARE_ACCOUNT_ID`,
`CLOUDFLARE_R2_BUCKET`, and `CLOUDFLARE_WORKERS_SUBDOMAIN` as variables and
`CLOUDFLARE_API_TOKEN` as a secret. Use a dedicated R2 sandbox bucket and an
account-owned token with permission to create and delete temporary Workers and
bind that bucket. The account needs a `workers.dev` subdomain.

The workflow deploys the current Worker bundle under a random name, checks an
Iceberg write and scan through the R2 binding, removes objects in its unique
`interop/` prefix, and deletes the Worker. Cleanup failures report the prefix
and Worker name for follow-up. Environment protection can require review before
the workflow starts.

To exercise large writes, concurrent scans, and snapshot history, set
`ICEBERG_WEB_STRESS_ROWS` to the number of rows per format. Set
`ICEBERG_WEB_STRESS_FILE_ROWS` to control file fan-out. The suite checks every
Arrow row, including both ends of the signed 64-bit range, Unicode, and nulls.

```sh
# Six million rows across Parquet, Avro, and ORC
ICEBERG_WEB_STRESS_ROWS=2000000 npm run test:web

# More than a thousand data files
ICEBERG_WEB_STRESS_ROWS=45000 ICEBERG_WEB_STRESS_FILE_ROWS=128 npm run test:web
```

Use the local workerd report to see the R2 calls per invocation. When choosing
a workload for deployment, check your Worker's CPU, memory, and subrequest
budgets.
[Workers platform limits]

## Release archives

Build both npm tarballs, checksums, and a separate source-map archive with
`npm run pack:release`. You'll find them in `release/`, or you can choose
an output directory with `npm run pack:release -- /path/to/release`. Both
packages take their version from the root package manifest.

Run `npm run test:package -- node ./release` to verify the exact tarballs in
that directory. Substitute `bun` or `deno` for those runtimes.

On a version tag, CI checks that the tag equals `v` followed by the package
version. Successful release runs expose the tested files as the
`verified-release` Actions artifact.

The source-map archive contains the emitted JavaScript with map references and
the matching maps with embedded TypeScript sources. Its `dist/` files can be
overlaid on a copy of the installed package for debugging.

## Interoperability fixtures

Set `ICEBERG_POSTGRES_TEST_URL` to a disposable PostgreSQL database for the Node
and Java PostgreSQL tests. Set `ICEBERG_REST_FIXTURE_JAR` to the fixture built
with `:iceberg-open-api:shadowJar` from the
[Java 1.12.0 source tag]
for the REST integration tests. Set `ICEBERG_S3MOCK_JAR`,
`ICEBERG_FAKE_GCS_SERVER`, or `ICEBERG_AZURITE_BLOB` alongside the fixture JAR
for the corresponding object storage tests.

Set `ICEBERG_REST_NATIVE_LINEAGE=1` with a fixture that returns
`data-sequence-number` for planned data files. This checks server-only v3
lineage against the catalog's raw plan. The scheduled Java REST job applies
`.github/iceberg-java-1.12.0-rest-scan-lineage.patch` before it builds the
fixture, then enables this check.

The job also runs the unpatched fixture with
`ICEBERG_REST_NATIVE_LINEAGE=0`. This checks the error shown when a
server-only scan needs a sequence number omitted from the plan.

Run `npm run ci -- java-rest` for the REST and SQLite suites with the
fixture JAR. Run `npm run ci -- storage` with the JAR and all three storage
emulators to exercise Java's S3, GCS, and Azure integrations.

For the Spark round trip, run `npm run ci -- spark release` with
`ICEBERG_REST_FIXTURE_JAR`, `ICEBERG_SPARK_SQL`, and
`ICEBERG_SPARK_RUNTIME_JAR` set. Point `ICEBERG_SPARK_SQL` to Spark's
`bin/spark-sql` and `ICEBERG_SPARK_RUNTIME_JAR` to its Iceberg runtime. Use
JDK 21.

Run `scripts/download-spark-fixtures.sh` with Bash from an empty fixture
directory. It downloads Spark 4.1.4 and the matching Iceberg 1.12.0 runtime.
The suite installs the checked archive, shares a temporary warehouse with
Spark, and checks SQL reads and deletes.

For the catalog tests, set `ICEBERG_SILO_BIN` to the Silo executable. Set
`ICEBERG_POLARIS_BIN` to Polaris's `bin/server` script and use JDK 21. Set
`ICEBERG_LAKEKEEPER_BIN` to the Lakekeeper executable and
`ICEBERG_LAKEKEEPER_TEST_URL` to a disposable UTF-8 PostgreSQL database that
allows schema creation. Set `ICEBERG_NESSIE_JAR` to the standalone runner and
`ICEBERG_GRAVITINO_HOME` to the extracted Gravitino Iceberg REST server
distribution. Set `ICEBERG_GRAVITINO_AWS_BUNDLE` to its Iceberg AWS bundle JAR
and `ICEBERG_GRAVITINO_JDBC_DRIVER` to the PostgreSQL JDBC driver JAR.
Gravitino uses the same disposable PostgreSQL server for its S3 warehouse.
Run `scripts/download-catalog-fixtures.sh` from a fixture directory to get
the pinned binaries. Run `npm run ci -- catalogs release` to verify the
published entry points and execute all four quickstart scripts using the
installed release candidate. The tests start their own processes on loopback.
[Catalog quickstarts](rest-catalogs.md)

### SQL engine interoperability

Run `npm run ci -- engines release` to execute the
[ClickHouse and DuckDB quickstarts](sql-engines.md) with the installed npm
tarball. Omit `release` to use a source build.

Run `scripts/download-engine-fixtures.sh` with Bash from the fixture
directory to download ClickHouse 26.9.40.9 and DuckDB 2.0.1 for Linux x64.
Set `ICEBERG_CLICKHOUSE_BIN` and `ICEBERG_DUCKDB_BIN` to the executables
in `engines/`. Use the Lakekeeper, Silo, and PostgreSQL settings from the
REST catalog suite above. DuckDB installs its `iceberg` and `httpfs`
extensions on the first run.

The suite checks local v2 reads and a table written by ClickHouse. Both
engines commit through the same Lakekeeper warehouse. TypeScript then
rewrites the ClickHouse manifests so DuckDB can read the new snapshot.
A separate DuckDB v3 test verifies Puffin deletion vectors.

### Cloud catalog sandboxes

Run `npm run ci -- cloud-catalogs release` with one or more of the variable
sets below to test the installed tarball. Omit `release` to use a source build.
Each set enables its suite when you supply its `_WAREHOUSE` variable.
Use an existing disposable namespace with permission to create, write,
read, and purge test tables. Each case that creates a table uses a unique name
and requests purge during cleanup.

- **AWS Glue with Lake Formation**. `ICEBERG_GLUE_TEST_WAREHOUSE` (Glue catalog
  ID), `ICEBERG_GLUE_TEST_REGION`, `ICEBERG_GLUE_TEST_NAMESPACE`, and
  `ICEBERG_GLUE_TEST_LOCATION` (sandbox S3 prefix). The AWS SDK uses its default
  credential chain for catalog requests. Configure the namespace to vend S3
  credentials.

The [AWS cloud workflow](../.github/workflows/cloud-interop.yml) runs the
Glue and signed S3 checks on demand. The S3 check writes and deletes two
uniquely named objects under `ICEBERG_GLUE_TEST_LOCATION`, including a
multipart upload. Run it locally with `npm run test:s3:cloud` and set
`ICEBERG_S3_TEST_REGION` and `ICEBERG_S3_TEST_LOCATION` to your sandbox values.
The credentials need `s3:PutObject`, `s3:GetObject`, `s3:DeleteObject`,
`s3:AbortMultipartUpload`, and `s3:ListBucket` for the missing-object check.
Use a disposable prefix with lifecycle rules for incomplete uploads and
noncurrent versions when bucket versioning is enabled.

Create the `iceberg-cloud-interop`
GitHub environment and set the four Glue variables above plus
`ICEBERG_AWS_INTEROP_ROLE_ARN`. Configure the role for
[GitHub OIDC](https://github.com/aws-actions/configure-aws-credentials)
with trust scoped to this repository and environment. Grant access to the
disposable Glue namespace, Lake Formation credential vending, and the sandbox
S3 prefix, including table cleanup. Environment protection rules can require
review before the workflow starts.

- **S3 Tables through Glue**. `ICEBERG_S3TABLES_TEST_WAREHOUSE` (the federated
  Glue catalog ID), `ICEBERG_S3TABLES_TEST_REGION`, and
  `ICEBERG_S3TABLES_TEST_NAMESPACE` (the S3 Tables namespace).
- **Google BigLake**. `ICEBERG_BIGLAKE_TEST_WAREHOUSE` (warehouse URI),
  `ICEBERG_BIGLAKE_TEST_PROJECT` (billing project),
  `ICEBERG_BIGLAKE_TEST_NAMESPACE`, and `ICEBERG_BIGLAKE_TEST_TOKEN` (Google
  OAuth access token). Enable credential vending for the catalog.
- **Microsoft Fabric OneLake**. `ICEBERG_ONELAKE_TEST_WAREHOUSE` (workspace ID
  followed by data-item ID, separated by a slash),
  `ICEBERG_ONELAKE_TEST_NAMESPACE` (for example `dbo`), and
  `ICEBERG_ONELAKE_TEST_TOKEN` (a Microsoft Entra token for Azure Storage).
- **Databricks Unity Catalog on AWS**. `ICEBERG_DATABRICKS_TEST_URL` (workspace
  URL), `ICEBERG_DATABRICKS_TEST_WAREHOUSE` (catalog name),
  `ICEBERG_DATABRICKS_TEST_NAMESPACE` (schema name),
  `ICEBERG_DATABRICKS_TEST_TOKEN` (OAuth token or PAT), and
  `ICEBERG_DATABRICKS_TEST_DELTA_TABLE`. Seed that Delta table with a nonempty
  `id BIGINT` column and enable Iceberg reads. The Delta case uses the seeded
  table for its read check.

[Iceberg Verification fixtures]:
https://github.com/apache/iceberg-verification/tree/583c0c1cc29e

[api-reference]: https://lakehouse-typescript.github.io/iceberg-typescript/

[Java 1.12.0 source tag]:
https://github.com/apache/iceberg/tree/apache-iceberg-1.12.0

[Workers platform limits]:
https://developers.cloudflare.com/workers/platform/limits/

