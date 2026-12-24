# Changelog

## 0.10.1 — 2026-12-23

- Preserve literal local path characters in `file:` locations and normalize
  local metadata locations consistently across catalogs and table writes.
- Reuse an open Puffin file when reading multiple deletion vectors from it.
- Validate predicate objects before cloning them and encode signed integers
  correctly for supported byte widths.
- Export the types used by the Arrow, Avro, storage, SQL, and Parquet
  entrypoints and verify them in the packed-package consumer test.

## 0.10.0 — 2026-12-21

### Breaking changes

- Separate read-only catalog tables into `ReadableCatalogTable`; `CatalogTable`
  now describes tables that also support writes and metadata changes.
- Use `TableReaderCatalog` for catalogs that load read-only table handles.

### Catalog and table APIs

- Add `bindTable()` for schema-checked scans and appends.
- Add catalog capability interfaces for table and view lifecycle operations,
  transactions, and registration.
- Add Unity Catalog REST support and stable error definitions through
  `iceberg-typescript/errors`.

### Format and write support

- Implement draft Iceberg v4 vector fields, encrypted root-manifest metadata,
  and timestamp lineage.
- Allow large `MERGE` operations to use an external source index.
- Improve v4 manifest traversal, schema validation, row batches, and snapshot
  cleanup.

## 0.9.0 — 2026-12-15

### Distributed compaction

- Plan compaction groups on a coordinator, execute file rewrites on workers,
  and validate the group results before publishing all replacements in one
  metadata commit.
- Export compaction plan and result serialization helpers from
  `iceberg-typescript/maintenance/distributed`.
- See the [distributed compaction guide](docs/api.md#distributed-compaction).

### Distributed REST scans

- Plan REST task groups for a fixed snapshot and scan them on workers while
  preserving Parquet byte ranges, delete files, and residual filters.
- See the [distributed REST scan guide](docs/api.md#distributed-rest-scans).

### REST table lifecycle

- Add table existence checks, renaming, dropping, and unregistration.
  Unregistration returns the final metadata and location while leaving table
  files available for registration elsewhere.
- Let `dropTable(id, { purge: true })` request removal of the table files.
- See the [REST table lifecycle guide](docs/api.md#manage-rest-table-lifecycle).

## 0.8.0 — 2026-12-12

### Breaking changes

- Import SQLite and PostgreSQL catalogs from `iceberg-typescript/catalog-sql`
  in place of `iceberg-typescript/sql`.
- Use `scan().where(expression)` for Iceberg predicates and
  `scan().filter(callback)` for JavaScript row callbacks.
- Remove the public `whenMatchedIsUnconditionalDelete` merge hint; merge
  validation always checks duplicate source keys.
- Send HTTP SQL statements in `query` and select `mode: "execute"` for writes.

### Other changes

- Write timestamps using an ISO string, a `Date`, or an exact `bigint`.
- Preserve runtime predicate callbacks when copying scan expressions.
- Update the schema, properties, and partition spec on catalog table handles.
- Bind REST table-handle writes to the loaded table UUID across retries.
- Advertise OpenAPI endpoint templates and accept both the configured and
  standard namespace separators.
- Convert GeoJSON geometries to and from WKB.
- Classify local storage read failures with `FILE_NOT_FOUND` or `IO_FAILURE`
  while preserving the native filesystem code and original error as `cause`.
- Return a fresh row cursor for each async iteration over a table scan.
- Enforce REST read restrictions, including required row filters, during scan
  planning and credential handling.
- Expose catalog error response details and map authorization, missing-file,
  and unsupported-feature errors to REST response codes.
- Support deeply readonly schemas in table creation APIs.
- Report scan execution time, storage bytes, task counts, and termination.
- Encode compact deletion-vector bitmaps as Roaring run containers.
- Verify deletion-vector interoperability with a pinned DuckDB release.

## 0.6.0 — 2026-12-07

- Add columnar scans and registration options to catalog table APIs.
- Write and validate v4 root manifest sizes in table snapshots.
- Strengthen table registration, location reservations, and recovery across
  catalog adapters.
- Improve Arrow dictionary projection, metadata caching, and shared validation
  across Parquet, Avro, and ORC.
- Record known v4 constraint violations as `invalid` in snapshot status.
- Expand catalog registration and v4 metadata conformance coverage.

## 0.5.0 — 2026-12-06

- Commit REST metadata changes and metadata-pointer checks atomically, so
  snapshot assertions can guard multi-table updates.
- Reuse table names after soft deletion while keeping previous metadata
  available for restoration.
- Reserve storage locations for unregistered tables and strengthen concurrent
  table registration.
- Add cancellation and sample-time options for task queue statistics.
- Share catalog schema and validation helpers across SQLite and PostgreSQL.
- Extend `commitTableMetadataTransaction()` with
  `MetastoreTableMetadataTransactionEntry`; catalog adapters should evaluate
  every check entry atomically with metadata changes.

## 0.4.0 — 2026-12-06

- Expose a synchronous lookup for validated table metadata in the `FileIO`
  cache.
- Add namespace-location details and metadata-only listing to catalog location
  indexes.
- Improve PostgreSQL namespace coordination, paging, and catalog location
  recovery under concurrent operations.
- Refine REST namespace responses, pagination, and idempotency handling.
- Return a null continuation token on the final REST catalog page, as the
  protocol specifies.
- Expand browser, Worker, and catalog regression checks for release packages.

## 0.3.0

- Add writable REST table handles, shared catalog interfaces, typed predicate
  builders, and table metadata accessors.
- Extend browser and Worker package exports and verify packed packages with
  Node.js, Bun, and Deno consumers.
- Improve local and remote catalog path safety, namespace listings, and
  metadata cleanup.
- Speed up Parquet and Arrow column scans, metadata planning, and bulk file
  cleanup.
- Validate REST access-token types and add cancellation options across catalog
  operations.
- Add a 0.2-to-0.3 migration guide and refresh the release documentation.

## 0.2.0

- Expand REST, SQLite, and PostgreSQL catalogs with safer namespace paths,
  transactional commits, metadata cleanup, and conformance coverage.
- Add MERGE match predicates, empty append checkpoints, and conflict-safe row
  updates.
- Support Iceberg-spec integer truncate widths across v1 through v4, with an
  optional Java-compatible mode.
- Improve Avro, Parquet, ORC, v4 manifest, and cloud storage handling.
- Refresh the quickstart, API guides, package metadata, and consumer checks.
