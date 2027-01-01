# API

[Project overview](../README.md) · [Quick start](../README.md#quickstart) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

Start with the [quickstart] to create and read a table. This guide shows how
to use the main APIs. The searchable [API reference] lists every function,
its inputs, outputs, and types.

Use the same `iceberg-typescript` package in Node.js, browsers, and Workers.
Your build tool selects the browser version for you.

On this page

- [Open a table](#open-a-table)
- [Manage REST table lifecycle](#manage-rest-table-lifecycle)
- [Read rows](#read-rows)
- [Write rows and files](#write-rows-and-files)
- [Maintain a table](#table-maintenance)
- [Use file codecs directly](#standalone-file-codecs)
- [Troubleshoot a failure](#troubleshoot-common-failures)

## Choose an import

- Local tables and table operations use `iceberg-typescript/table`.
- SQLite and PostgreSQL catalogs use `iceberg-typescript/catalog-sql`.
- REST requests, transactions, and options use `iceberg-typescript/rest`.
  REST handlers use `iceberg-typescript/server`.
- AWS Glue and Basin Catalog use `iceberg-typescript/glue` and
  `iceberg-typescript/basin`.
- Scan functions and types use `iceberg-typescript/scan`. Predicate helpers
  use `iceberg-typescript/expressions`.
- Arrow scans use `iceberg-typescript/arrow`.
- Metadata and manifest utilities use `iceberg-typescript/metadata` and
  `iceberg-typescript/manifests`. View and function metadata use
  `iceberg-typescript/catalog-metadata`.
- Standalone file formats use `iceberg-typescript/avro`,
  `iceberg-typescript/orc`, `iceberg-typescript/parquet`, and
  `iceberg-typescript/puffin`.
- Storage adapters use `iceberg-typescript/storage`, `iceberg-typescript/s3`,
  `iceberg-typescript/r2`, `iceberg-typescript/gcs`, and
  `iceberg-typescript/azure`.
- The standalone web bundle includes scan and format helpers at
  `iceberg-typescript/web`.
- Maintenance, encryption, Variant, and Zstandard helpers use
  `iceberg-typescript/maintenance`, `iceberg-typescript/encryption`,
  `iceberg-typescript/variant`, and `iceberg-typescript/zstd`. Distributed
  compaction serialization and commit helpers use
  `iceberg-typescript/maintenance/distributed`.

## Open a table

- **`LocalTable.create(directory, schema, options)`**. Create a writable
  directory-backed table. `formatVersion` defaults to 2.
  Use `formatVersion` for Local, SQL, and REST table creation. The string
  property `format-version` also works. Supply the same value if you use
  both forms. REST catalog overrides take precedence.
- **`LocalTable.open(directory, options)`**. Open a directory-backed table at
  its latest published version.
- **`IcebergTable.fromMetadata(location, io, options)`**. Open a read-only
  handle to a metadata file. Supply a `FileIO` for remote storage. Pass
  `{ strictSchemaVersion: true }` in `options` to validate schema features
  against the declared format version. This option is also available on
  `IcebergTable.fromMetadataJson()`.
- **`catalog.loadTable(id)`**. Load a table through a SQL or REST catalog,
  then call the shared `table.scan(options)` or a table write method. REST
  handles use the catalog's permissions, storage credentials, and planning.
  You can also read directly with `RestCatalog.scan(id, options)`.

`Catalog` describes table operations. Catalogs that support namespace and view
operations also implement `SupportsNamespaces` and `ViewCatalog`, so adapters
can expose those capabilities independently. Use `TableReaderCatalog` for
discovery and loading. Capability checks such as `isRegisterableCatalog()`
and `isTransactionalCatalog()` expose registration and atomic transactions
when a catalog supports them.
Namespace, table, and view metadata reads and mutations accept an optional
`{ signal }` to cancel work in flight.

A table handle stays on the metadata version it opened. Local, SQL, and REST
writes return an updated handle. Call `refresh()` to open the latest version.
In v1–v3, `updateLocation()` sends future writes to the new location. Existing
file paths stay the same. Reopen a local table with its original directory,
or a catalog table with its identifier.
[Draft v4 location handling](feature-status.md#table-location)

A copied local directory still refers to the original files. You can read
the copy while those files are available. If neither the table location nor
the previous metadata directory matches, `LocalTable.open()` blocks writes.
Use `{ allowLocationMismatch: true }` only if you intend to write to the
original location. The copy continues to share the original storage.

`table.metadata` and `table.schema` are cached, deeply read-only values. Clone
either value before editing it, for example with
`const metadata = structuredClone(table.metadata)`.
Use `currentSnapshot()`, `spec()`, `properties()`, `location()`, `uuid()`, and
`refs()` for typed access to frequently used table metadata.
Run Node with `--enable-source-maps` to show TypeScript locations in stack
traces from the published package.

Use `RestCatalog.loadTableMetadata(id)` for the REST response and its ETag.
Pass that ETag to `loadTableMetadataIfChanged()` to check a cached response.
An `undefined` result means your cache is current. Pass `expectedUuid` to
verify the identity of a table you load or reopen.

Use `getCachedTableMetadata(io, location)` from `iceberg-typescript/table` to
check the `FileIO` metadata cache synchronously. It returns the metadata for
that cached location, or `undefined` on a cache miss.

### Define and create a table

Use `defineSchema()` to create a table. It assigns field IDs in declaration
order and skips IDs already set in the schema. Pass `{ id }` to a field
constructor to set an ID yourself.

For nested fields, structs use a `fields` array. Lists use `element`,
`elementId`, and `elementRequired`. Maps use `key`, `value`, `keyId`,
`valueId`, and `valueRequired`. List elements and map values are optional by
default. Pass column names in `{ identifierFields }` to set identifier fields.
When you change a schema, use the schema editor to keep each column's field ID.

```js
import {
  bucket, defineSchema, optional, partitionBy, required,
} from 'iceberg-typescript';

const schema = defineSchema([
  required('id', 'long'),
  optional('message', 'string'),
]);

const table = await catalog.createTable(id, schema, {
  partitionSpec: partitionBy(schema, [bucket('id', 16)]),
});
```

`partitionBy()` resolves column names and assigns partition field IDs
starting at 1000. Give a transform an explicit name to replace its generated
name. Pass the target `formatVersion` to validate for that version.
`LocalTable.create(directory, schema, options)` accepts the same schema and
partition spec. Creation also accepts Iceberg schema and partition objects
directly. Use `updatePartitionSpec()` to change partitioning for future writes.
Integer and long `truncate` partitions accept positive widths from the Iceberg
spec in every format version. Set `write.partition.truncate-mode` to
`java-compatible` when Java readers need power-of-two widths.
[Iceberg partition transforms]

For a v3 table, use nanosecond timestamp types and geometry columns directly
in the schema. `geoJSONToWkb()` converts standard GeoJSON geometries to WKB for
geometry values, and `wkbToGeoJSON()` converts them back.

```js
import {
  defineSchema, geoJSONToWkb, optional, required,
} from 'iceberg-typescript';

const eventSchema = defineSchema([
  required('observed_at', 'timestamptz_ns'),
  optional('shape', 'geometry'),
]);

const events = await catalog.createTable(id, eventSchema, {
  formatVersion: 3,
});
await events.append([{
  observed_at: '2026-12-09T12:30:00.123456789Z',
  shape: geoJSONToWkb({ type: 'Point', coordinates: [-73.98, 40.75] }),
}]);
```

### List catalog resources

SQLite, PostgreSQL, and REST have array methods named `listNamespaces()`,
`listTables()`, `listViews()`, and `listFunctions()`. They also have matching
async iterators named `iterateNamespaces()`, `iterateTables()`,
`iterateViews()`, and `iterateFunctions()`. All methods accept
`{ limit, pageSize, signal }`.

The `TableCatalog`, `SupportsNamespaces`, and `ViewCatalog` interfaces expose
the matching iterator methods as optional capabilities, so generic catalog
code can stream listings when an implementation provides them.

`limit` is a nonnegative safe integer. It sets the maximum number of returned
items. `pageSize` is an integer from 1 to 10,000. It sets the number of items
fetched in each request or database page. A limit of zero returns an empty
list. REST uses the catalog's page size when configured. SQL iterators fetch
100 items per page by default. SQL array methods use one query by default.
They use pages when you set `limit` or `pageSize`. Iterators fetch pages as
needed and stop at the limit or when you stop iterating.

```ts
const namespace = ['analytics'];
const tables = await catalog.listTables(namespace, {
  limit: 100,
  pageSize: 25,
});

for await (const table of catalog.iterateTables(namespace, { limit: 100 })) {
  console.log(table.name);
}
```

`createTable(id, schema, options)` returns a table handle for reads and writes.
Use `table.append(rows)` and the table handle's other write methods to commit
changes. Use `createTableResponse(id, options)` when you need the raw REST
response.

### Manage REST table lifecycle

The REST client provides four table lifecycle methods according to the
connected catalog's advertised endpoint capabilities:

- **`tableExists(id)`**. Check whether the catalog has a table. An absent table
  returns `false`.
- **`renameTable(source, destination)`**. Move a table to a new identifier.
- **`dropTable(id, options)`**. Remove the catalog entry and return whether it
  was present. Pass `{ purge: true }` to ask the catalog to remove the table
  files with the entry.
- **`unregisterTable(id)`**. Release the table name while keeping its metadata
  and files available. The method returns the final metadata and
  `metadataLocation`, which can be used to register the table under another
  identifier where the destination catalog supports registration.

## Read rows

### Choose columns and filters

Use `columns` to choose what each result row contains. Use `where` to choose
which rows match. A filter can use any field in the table.

Use `details.region` or `['details', 'region']` to select `region` inside
`details`. If a top-level field is named `details.region`, the string selects
that top-level field. Use an array to spell out each step of a path when a
field name contains a dot. Selecting values inside a list or map returns them
in the same list or map structure.

Build Iceberg predicates with the Java-style `Expressions` helpers and pass
them to `where()`. Pass a JavaScript row callback to `filter()`.
For timestamp predicates, a JavaScript `number` or `Date` is interpreted as
epoch milliseconds. Use a `bigint` for exact microsecond or nanosecond values.

```ts
import { Expressions } from 'iceberg-typescript';

const where = Expressions.and(
  Expressions.equal('region', 'west'),
  Expressions.notIn('status', ['closed', 'archived']),
);
const rows = await Array.fromAsync(table.scan().where(where).rows());
```

Predicates can also be written as objects, including in JSON configuration.
Comparisons use a `column` and `value`, and `in` uses `values`. Combine
predicates with `and` or `or` and a `predicates` array. Negation uses a
single `predicate`.

```ts
import type { Predicate } from 'iceberg-typescript';

const where: Predicate = {
  op: 'and',
  predicates: [
    { op: 'eq', column: 'region', value: 'west' },
    { op: 'not', predicate: { op: 'in', column: 'status',
      values: ['closed', 'archived'] } },
  ],
};
```

Comparison operators include `eq`, `neq`, `lt`, `lte`, `gt`, and `gte`.
Use `starts-with` or `not-starts-with` with a string value.

Use `is-null` and `is-nan` to test for null and NaN. When comparing with an
ordinary literal, `neq` and `NOT IN` match both values. Ordered comparisons
match comparable values and leave out null and NaN. `NOT` flips the result
of its operand.
Floating-point predicates distinguish `-0.0` from `+0.0` and order `-0.0`
first. REST scans apply filters with signed-zero literals on the client.

### Choose a scan method

- **`scan(options)`**. A reusable scan builder that iterates one row object at
  a time
- **`scanRowBatches(options)`**. Arrays of row objects
- **`scanColumns(options)`**. Batches with `rowCount` and `columns` keyed by
  field name
- **`countRows(options)`**. Exact visible row count as a `bigint`
- **`aggregate(requests, options)`**. Results in request order for `count`,
  `count-null`, `min`, and `max`

Each call captures its column paths, filter values, and snapshot selection.
You can reuse and edit those inputs for a later call. A scan keeps its
original selection while you iterate.

For example, use column names in aggregate requests and read the current
snapshot ID from the table metadata.

```ts
const [minimum] = await table.aggregate([{ op: 'min', column: 'id' }]);
const snapshotId = table.currentSnapshot()?.['snapshot-id'];
if (snapshotId !== undefined) {
  const rows = await Array.fromAsync(table.scan().useSnapshot(snapshotId));
}
```

Refine a scan before choosing its output. Each fluent method returns a scan
with updated options. `where()` adds an Iceberg predicate, `select()` sets the
returned columns, and `limit()` caps visible rows. Repeated `where()` calls
combine with `and`. Use `useSnapshot()`, `useRef()`, or `asOf()` to select the
table version. Use `batchSize()` for batch output and `withOptions()` for scan
settings such as cancellation, concurrency, and read limits. The scan can be
iterated directly for rows or called with `rows()`, `rowBatches()`, or
`columns()` to select an output explicitly. On an `IcebergTable`, `planFiles()`
and `planTasks()` plan the configured scan.

Use `withReadLimits()` to update individual budgets. Both scans below share
the same storage allowance. The preview also sets a page budget and returns
up to ten visible rows.

```ts
const base = table.scan()
  .withReadLimits({ inFlightReadBytes: 8 * 1024 * 1024 });
const preview = base.withReadLimits({ parquetPageValues: 100_000 }).limit(10);
const rows = await Array.fromAsync(preview);
```

Each call captures the supplied values and keeps the original scan available.
Use `withOptions({ readLimits: {} })` to restore all reader defaults.

`limit(n)` sets the maximum number of visible rows after filters and deletes.
Server-planned REST scans request more task pages as needed. Use
`minRowsRequested(n)` to suggest a row target for the REST planner's first
task response. The scan still returns the same number of rows.

In TypeScript, bind a table to a schema created with `defineSchema()` to type
its rows and custom `filter` callbacks. The binding checks the table's fields
and tracks their Iceberg IDs across schema changes. Bound scans check column
names in `select()`, `where()`, and scan options using the schema's spelling.
`select()` narrows the output to the chosen fields. Nested struct paths, list
elements, and map values keep their types. Use a path tuple for a field name
containing a dot. The filter callback receives the full source row. For
arbitrary strings, use the underlying table's `scan()` method.

```ts
import { bindTable } from 'iceberg-typescript';

const events = bindTable(table, schema);
const scan = events.scan({
  filter: (row) => row.id >= 10n,
})
  .where({ op: 'gte', column: 'id', value: 10n })
  .select(['id', 'message'])
  .limit(100);

for await (const row of scan.rows()) {
  console.log(row.id, row.message?.toUpperCase());
}

for await (const rows of scan.rowBatches()) {
  console.log(rows.length);
}

// For a local IcebergTable, plan the files for this scan.
const files = await scan.planFiles();
```

For a runtime choice among known names, use a union of schema names. Fixed
columns keep their value types. A selected nullable field has a value or
`null`. Columns chosen at runtime are optional on each row and on
`batch.columns`.

```ts
function preview(extra: readonly ('message' | '_file')[]) {
  return events.scan().select(['id', ...extra]).limit(10);
}

for await (const batch of preview(['_file']).columns()) {
  const ids: readonly bigint[] = batch.columns.id;
  console.log(ids.length, batch.columns._file?.[0]);
}
```

For a new local table, use
`const events = await LocalTable.createBound(directory, schema)` to create
the table and start with typed scans and appends. It accepts the same
`CreateLocalTableOptions` as `LocalTable.create()`. For an existing table, use
`const events = await LocalTable.openBound(directory, schema)` to open and
bind in one call. It matches the declared fields by name, type and requiredness,
then tracks their stored IDs. Additional table fields are welcome. A mismatch
raises `SCHEMA_MISMATCH` before the first scan or append. Use `events.table`
for the underlying local handle.

Bound handles expose the counting and aggregation methods supported by the
table. For example, a local table with a `long` ID and a string message
returns a `bigint` count and a `string | null` minimum. TypeScript infers
each result in request order.

```ts
const [count, firstMessage] = await events.aggregate([
  { op: 'count' },
  { op: 'min', column: 'message' },
], { where: { op: 'gte', column: 'id', value: 10n } });
const withMessages = await events.countRows({
  where: { op: 'not-null', column: 'message' },
});
```

Use `count` with a column to count its non-null values, or `count-null` to
count its null values. For a nested path, a null parent contributes a null
value. Bound references use the declared schema to distinguish a nested path
from a top-level name containing a dot. If a data field shares a name with
a metadata column such as `_file`, include that field in the binding to read
it with its stored type.

Writable table handles also expose `events.append(rows)`. It returns an updated
bound handle. Scans and appends check the fields used by the binding, including
when selecting a historical snapshot or retrying a write. Use `refresh()` to
load the latest table state and check the binding against it.

To scan or count with `RestCatalog`, pass the table identifier first. An
open table can use statistics from manifests or values from partitions when
they give an exact answer. A count reads rows when it needs to check a filter
or apply a delete. If `min` or `max` returns `null`, the matching set was empty
or all matching values were null. Floating-point `max` returns `NaN` when any
matching value is `NaN`.

### Set scan options

- **`snapshotId`, `ref`, `asOf`**. Select a snapshot, branch or tag, or
  timestamp. Pass a `Date`, a safe integer, or a `bigint` to `asOf`.
  Integer values use epoch milliseconds. Metadata timestamps use numbers in
  the safe-integer range and `bigint` for larger magnitudes.
- **`caseSensitive`**. Defaults to `true`. Use `false` to match names
  case-insensitively and keep the schema's spelling in the result. Use exact
  case to distinguish field names that differ only by case.
- **`limit`**. Cap visible rows after filters and deletes. Pass a nonnegative
  safe integer or a `bigint` through `2^63 - 1`. Use `0` for an empty result
  before reading data.
- **`batchSize`**. Caps rows per batch for row-batch, column, and Arrow scans.
  Defaults to 16,384.
- **`fileConcurrency`**. Maximum number of Parquet tasks that can read at the
  same time, including the active task. For remote storage with range-read
  support, the default is 8 for unbounded scans and limits that can use file
  row counts. Local scans, filtered limits, and REST scans with vended
  credentials default to 1. On local storage, unfiltered native-column scans
  can read ahead by up to 8 small Parquet files. An unbounded remote scan can
  queue up to 32 small plaintext Parquet files. Each file can be up to 16 KiB.
  The scan decodes each file when it is needed. Automatic remote read-ahead
  uses an 8 MiB buffer budget. Set this budget in `readLimits`.
- **`rowGroupConcurrency`**. Maximum Parquet row groups reading ahead per task.
  Defaults to 1.
- **`signal`**. Cancels the scan. Closing the iterator also cancels pending
  reads on built-in storage adapters.
- **`readLimits`**. Sets limits for storage reads and file decoders. A scan can
  return small batches and still read a large page or build a large
  equality-delete index. Byte budgets and decoder limits apply to different
  parts of the read. Set each budget to a positive safe integer. Scans and
  standalone readers capture these settings before reading. Use
  `validateReadLimits(value)` to check configuration from JSON and narrow it to
  `ReadLimits | undefined`. Omitted settings use the reader defaults.
  - **Storage reads.** `inFlightReadBytes` shares a byte budget across
    outstanding storage requests during scans and planning. Reads wait for
    capacity. Requests over budget return `DATA_SIZE_LIMIT`.
    Whole-file reads use the known file length or the storage adapter's
    `size()`. Each request returns its allowance when it finishes. Standalone
    range readers accept this option too.
  - **Parquet read-ahead.** `readAheadBufferBytes` shares a byte budget across
    Parquet files and row groups. Before fetching ranges, speculative groups
    reserve space for input bytes. The reader also counts decoded buffers
    while it keeps them. If a combined request exceeds the budget, the reader
    tries the required ranges directly. If a speculative group exceeds it,
    the reader waits and reads it in scan order. The current group follows the
    per-page limits below. Whole-file adapters read each file when the scan
    reaches it. Standalone Parquet range readers accept this
    option too.
  - **Equality deletes.** `equalityDeleteKeyBytes` limits estimated key
    storage across all equality-delete indexes in a scan. Duplicate keys in
    one delete file share an entry. The default is 64 MiB. Exceeding the limit
    returns `DATA_SIZE_LIMIT`.
  - **Puffin.** `puffinBlobBytes` limits deletion-vector and statistics blobs.
    `puffinFooterBytes` limits their footers. These options also apply to
    `openPuffin()` and `readTableStatistics()`. Both byte limits default to
    256 MiB.
  - **Avro.** Use `avroStoredBlockBytes`, `avroDecodedBlockBytes`,
    `avroBlockRecords`, and `avroCollectionItems` for manifest lists,
    manifests, data and delete files, and standalone `decodeAvro()` and
    `decodeAvroFile()` reads. The byte limits default to 256 MiB. The defaults
    are 10 million records per block and 1 million array items and map entries
    per record.
  - **Parquet.** `parquetFooterBytes` caps serialized footer bytes per file
    (default 256 MiB). `parquetStoredPageBytes`, `parquetDecodedPageBytes`,
    and `parquetPageValues` cap stored page bodies, uncompressed page bodies,
    and values per data or dictionary page. Defaults are the format's signed
    32-bit maximum for stored page bodies, 256 MiB for uncompressed page
    bodies, and 16,777,216 values per page. Limits apply to pages the reader
    uses.
  - **ORC.** `orcStoredStreamBytes` and `orcDecodedStreamBytes` cap each
    stream or metadata section the reader uses, including selected ranges.
    The decoded limit defaults to 256 MiB with every compression codec. The
    stored limit is optional. `orcDictionaryItems` caps entries in one string
    dictionary. `orcCollectionItems` caps the total items in one list or map
    column per decoded batch. Both default to 10 million items.
- **`metricsReporter`**. Receives completed planning metrics. Set `estimateRows`
  to request advisory estimates for direct equality or `IN` predicates when
  matching Puffin statistics are available.
- **`executionMetricsReporter`**. Once iteration begins, row, row-batch, and
  column scans send one report when their iterator closes. `elapsedNs` includes
  time between reads.
  `storageReadBytes` counts bytes returned by storage reads during the scan.
  `dataFileTasksStarted`
  counts data-file tasks passed to the reader, including split ranges.
  `termination` is `completed`, `cancelled`, `failed`, or `consumer-stopped`.
  Reporter failures are isolated from scan results. Reports are scheduled
  asynchronously, so iterator timing stays independent of reporter work. After
  scans close and planning finishes, call `await flushScanMetrics()` to complete
  queued reports before shutdown. The flush raises an `AggregateError` when one
  or more reporters fail, with the total failure count in its message.

### JavaScript values returned by scans

| Iceberg value | JavaScript value |
| --- | --- |
| Long values, snapshot IDs, and row IDs | `bigint` |
| Dates | Days since the Unix epoch |
| `time` | `bigint` microseconds since midnight |
| `timestamp` and `timestamptz` | `bigint` microseconds since the Unix epoch |
| `timestamp_ns`, `timestamptz_ns` | `bigint` nanoseconds since the Unix epoch |
| Decimals | Strings |
| Binary values | Byte arrays |
| Maps | JavaScript `Map` objects |

Write timestamp columns with an ISO timestamp string, a `Date`, or a
`bigint` in the column's specified unit. Use `new Date(milliseconds)` to
write a JavaScript epoch-millisecond value.

A map with a `-0` key reads as ordered `[key, value]` pairs. This keeps `-0`
and `0` distinct. Row writes accept maps and ordered pairs.

### Read row metadata

Select or filter on `_file`, `_pos`, `_spec_id`, `_partition`, and `_deleted`.
Positions are zero-based within the file. Selecting or filtering on `_deleted`
includes deleted rows so the scan can report their status. For v3 and v4, use
`_row_id` and `_last_updated_sequence_number` to read lineage.

### Filter spatial data

For `geometry` and `geography` columns, use `bbox-intersects` to match
rows whose spatial envelopes intersect a query box. Use the column's CRS.
For geography, a box with `xmin > xmax` crosses the antimeridian.
Geography filters support spherical edges and the Vincenty, Thomas, Andoyer,
and Karney algorithms on WGS84, including `OGC:CRS84` and `EPSG:4326`.
Geography points can use any edge interpolation setting.

```ts
const rows = table.scan({
  where: {
    op: 'bbox-intersects',
    column: 'route',
    bounds: { xmin: 175, xmax: -175, ymin: 30, ymax: 65 },
  },
});
```

Geography envelopes include latitude extrema along geodesic edges and poles
inside the smaller spherical interior of a polygon. Interior rings can exclude
a pole. Edges with an unambiguous minor arc produce a row envelope. REST scans
evaluate this predicate in the client.

### Read column batches

Use `scanColumns()` to work with whole columns at a time. The shared
`CatalogTable` interface exposes it for tables loaded from any catalog.
Try this loop in the quickstart in place of the `scan()` loop.
It prints a batch for each ID.
[Quickstart]

```js
for await (const { rowCount, columns } of table.scanColumns({
  columns: ["id"],
  batchSize: 1,
})) {
  console.log(rowCount, columns.id);
}
```

### Arrow scans

Use [arrow-typescript](https://github.com/Lakehouse-Typescript/arrow-typescript)
as the optional Arrow runtime for local, SQL, and REST tables. Import from
`iceberg-typescript/arrow` in Node.js or through a browser or Worker bundler.
With a local Arrow checkout, run `npm pack` in that checkout and install the
resulting tarball in your application.

- **`scanArrow(table, options?)`**. Arrow record batches, including
  one zero-row batch for an empty result
- **`scanArrowIPC(table, options?)`**. Byte chunks from one Arrow IPC stream
- **`scanRestArrow(catalog, id, options?)`** and
  **`scanRestArrowIPC(catalog, id, options?)`**. Scan a REST table by identifier

Top-level string fields use Arrow dictionary arrays by default, keeping repeated
values compact within each batch. Set `arrowStringEncoding: "utf8"` to request
plain UTF-8 arrays. For mostly unique strings such as customer IDs, plain
UTF-8 lets the IPC writer process each batch independently. Dictionary IPC
retains a lookup table of distinct strings across the stream.

`scanArrow` and `scanRestArrow` return `arrow-typescript` record batches.
Use `batch.getChild(name)` or `batch.columns[index]`, and read metadata with
`batch.schema.fields[index].metadata['PARQUET:field_id']`. Dates use epoch
days, times and timestamps use integer counts in the declared unit, and
decimals use unscaled bigints. Structs yield plain objects, lists yield arrays
and maps yield ordered entry pairs.

```js
import { scanArrowIPC } from 'iceberg-typescript/arrow';
import { readIPCStream } from 'arrow-typescript';

for await (const batch of readIPCStream(scanArrowIPC(table))) {
  console.log(batch.numRows, batch.getChild('id')?.get(0));
}
```

Pass planned file tasks as the third argument to `scanArrow` or
`scanArrowIPC` when scanning an `IcebergTable` with an existing plan.

### Plan scans

`planFiles()` returns tasks for data files and the deletes that apply to each
file. A task can include a `residual` filter that your reader must still apply
to rows. Use `statsFields` to choose which stored column metrics to include;
an empty array omits them. Planning loads only the metric arrays needed for
pruning or delete matching.
If your reader handles filtering separately, set `ignoreResiduals` to omit
these filters.

`planTasks()` groups files and Parquet ranges by estimated read cost. Use
`iterateTaskGroups()` to process each group as soon as it is ready. The loop
may read manifests, so handle errors around the whole loop. Pass a group as the
second argument to `scan()` or `scanColumns()`.

Local plans capture the filter and its case sensitivity when you start
planning. Pass the tasks back to the same table to apply the remaining filter.
This example reads the row at position zero in each file when that row is
visible. The result contains just the table columns.

```ts
const tasks = await table.planFiles({
  where: { op: 'eq', column: '_pos', value: 0n },
});
for await (const row of table.scan({}, tasks)) {
  console.log(row);
}
```

You can combine metadata and data columns in one filter. The planner uses
data conditions to skip files when possible. The reader checks the full
filter with the row metadata. Keep plans with runtime predicates in the
process that created them so the reader can call the original function.

When several workers scan groups, give them the same metadata version,
snapshot, and filters. Each task carries this information so a scan can detect
a mismatch. Use `splitScanTasks()` to split groups into individual ranges.
Row positions and lineage always refer to the original file.

REST scans choose server or client planning based on catalog features and the
selected snapshot. Set `planning: 'server'` or `planning: 'client'` to choose
one explicitly. For tables with read restrictions, use `catalog.scan()` or a
catalog batch method. The catalog applies row filters and masks before caller
callbacks see the result. See
[REST configuration](configuration.md#rest-catalog) and
[draft v4 scan planning].

For server plans, the client checks delete references against each data file.
Equality deletes apply to older data in the same partition, or across
partitions if the delete spec is unpartitioned. Position deletes can also
apply to data with the same sequence number. When the plan omits either
sequence number, the client relies on the server for that comparison.

#### Distributed REST scans

Call `planTableTaskGroups()` once on the coordinator to pin the work to one
snapshot. Each entry in `taskGroups` is an independently scannable unit. Send
the complete group with its snapshot, storage credentials, and optional plan
context to a worker. Preserve every task field so Parquet byte ranges, delete
files, and residual filters stay with the planned work. Use a transport that
preserves `bigint` values, maps, and byte arrays. Store plan messages with the
same access controls as storage credentials.

```ts
import type { RestScanTaskGroup } from 'iceberg-typescript';

const plan = await coordinator.planTableTaskGroups(id, {
  snapshotId: requestedSnapshot,
  columns: ['event_id'],
});
const { snapshotId } = plan;
const workerGroups: RestScanTaskGroup[] = snapshotId === null
  ? []
  : plan.taskGroups.map((tasks) => ({
      snapshotId,
      tasks,
      storageCredentials: plan.storageCredentials,
      ...(plan.planId !== undefined && { planId: plan.planId }),
      ...(plan.metadataLocation !== undefined && {
        metadataLocation: plan.metadataLocation,
      }),
      ...(plan.tableUuid !== undefined && { tableUuid: plan.tableUuid }),
    }));

for (const group of workerGroups) {
  await queue.send(group)
}

async function processWorkerGroup(workerGroup: RestScanTaskGroup) {
  for await (const row of worker.scanPlannedTaskGroup(id, workerGroup, {
    columns: ['event_id'],
  })) {
    await output.write(row);
  }
}
```

The queue and `output` methods are application code. Keep worker scan columns
and filters aligned with the plan. For catalogs that apply row filters or
masks, use `catalog.scan()` or a catalog batch method so those policies remain
in the read path.

### Read changes and metadata

- **`scanAppends(options)`**. Read rows added by append snapshots. Select the
  start with `fromSnapshotExclusive` or `fromSnapshotInclusive` and the end with
  `toSnapshot`. Bounds can be snapshot IDs or tag names. Select a range where
  each snapshot records its operation.
- **`scanChanges(options)`**. Read inserts and deletes in snapshot order. Set
  `computeUpdates` to pair changes by identifier fields within each snapshot.
  Use client planning for REST changelogs.
- **`scanMetadata(name, options)`**. Read Iceberg metadata tables such as
  `snapshots`, `history`, `files`, `manifests`, or `position_deletes`.
- **`diffSnapshotFiles(from, to, options)`**. Compare data and delete file
  membership between two snapshots.

## Write rows and files

Import `ContentFileDescriptor` from `iceberg-typescript/manifests` to build data
and delete file descriptors.
Manifest readers return `ContentFile`, a union of validated file types.
Use `DataFile` for the data-file case. When registering existing data files
with `appendFiles()`, import `DataFileDescriptor` from `iceberg-typescript`.

Row changes capture filters, fixed update patches, merge keys and delete
column lists when you call the method. Retries use those same values.
The writer consumes input rows as it iterates. Update callbacks can run
again if a retry needs a new plan.

Use `expectedSnapshotId` to pin a write to a branch head, or pass `null` to
require an empty branch. Use `expectedSchema` to check field IDs, names,
types, and requiredness. Writes that accept these options check them before
reading input and again on retry. Each REST transaction step checks the
branch and schema produced by the preceding steps.

- **`append(rows, options)`**. Add iterable or async iterable rows to a
  snapshot.
- **`replacePartitions(rows, options)`**. Replace the partitions represented by
  incoming rows. By default, empty input keeps the current snapshot. An
  explicit `overwriteByRowFilter` replaces whole files matching the filter
  even with empty input. Setting it to `true` with empty input removes all
  rows from the target branch. On an unpartitioned table, a nonempty input
  replaces the branch contents by default. A retry preserves concurrent
  changes in other partitions and reports a conflict for changes in the
  target partitions. Choose `conflict: 'replace-latest'` to replace the latest
  contents of those partitions using the prepared files. For ambiguous wide
  integer truncation partitions shared with Java, use `deleteWhere()` and
  `append()` in one transaction to replace rows by predicate.
- **`deleteWhere(where, options)`**. Delete matching visible rows.
- **`updateWhere(where, patch, options)`**. Change top-level fields on matching
  visible rows. A struct assignment replaces the whole struct. Use
  [column files](feature-status.md#column-files) for draft v4 updates.
- **`mergeInto(rows, options)`**. Insert, update, or delete by key in one
  commit. Give each source row a unique key. The merge checks keys before
  writing files.
- **`appendFiles(files, options)`**. Register existing files. Use
  `describeDataFile()` to derive a data file descriptor.
- **`appendManifests(paths, options)`**. Add data files described by unassigned
  Avro data manifests or native v4 Parquet leaf manifests. Native v4 tables
  can reuse the Parquet leaf and assign its snapshot and row IDs in the root
  manifest. V1 manifests are rewritten to assign the new snapshot ID.
  Automatic merging may rewrite imported Avro manifests. Supplied files remain
  untouched when rewritten. Files reused directly become part of the table's
  snapshot metadata and must remain available until they expire.
- **`overwriteFiles(where, files, options)`**. Replace whole files proven to
  match the predicate with prewritten files.
- **`rowDelta(files, options)` or `rewriteFiles(files, options)`**. Publish
  changes to prewritten files or equivalent replacements in one snapshot.
- **`removeFiles(paths, options)`**. Remove live data files from a branch's
  snapshot.

Encode values for a v3 `variant` column with `encodeVariant()` before writing:

```ts
import { encodeVariant } from 'iceberg-typescript/variant';

await table.append([{ id: 1n, payload: encodeVariant({ source: 'web' }) }]);
```

Pass `snapshotSummary` on a snapshot-producing write to add custom string
properties to the new snapshot. These properties are combined with the
generated operation summary.

### Import existing data files

V2 and later data-file imports check the physical row count, schema, partition
values, and any declared sort order. They rebuild the supplied column
statistics using the table's metrics settings. If validation needs to read
encrypted ORC columns, pass `orc.keyProvider` to `appendFiles()`.

Imports validate up to eight data files at a time. Set `fileConcurrency` to a
positive integer to tune storage traffic and memory use. For example,
`await table.appendFiles(files, { fileConcurrency: 4 })` checks up to four
files at once and preserves input order within each partition spec. Use
`1` for serial reads. The same option applies to data files added through
`appendManifests()`, `overwriteFiles()`, `rowDelta()`, and `rewriteFiles()`.

For a metadata-only migration or files from a trusted Iceberg writer, pass
`{ trustFileMetadata: true }` to `appendFiles()`. This uses the supplied
partition values, sort order, and statistics. `appendManifests()` uses values
from the manifest for v2 and v3. For v4, it checks physical partition values
and sort order by default. It keeps verified statistics when writing native
leaf manifests with the commit's snapshot ID. Both methods check physical row
counts and schema compatibility.

V2 imports also check required values. They can use identity partitions to
fill columns missing from the file. For an Avro migration, use files with
complete field IDs or use the table's name mapping throughout the file.

For v3 and v4 imports, include fields with active write defaults in the file or
provide them through identity partitions. To apply current write defaults to
new rows, use `append()`. For historical files, pass
`{ allowMissingWriteDefaults: true }` to `appendFiles()` or
`appendManifests()` to use the schema's initial defaults for missing fields.
For files with file-level encryption, supply key metadata. V3 and v4 imports
preserve existing row lineage and assign it to files that need it.

### Write or import row deletes

Use `deletePositions()` with file paths and zero-based physical positions.
Use `deleteEqual()` for equality deletes. Equality keys can select primitive
fields inside structs, and `partitionSpec` controls whether a delete is global
or partition-scoped. Global equality deletes use an existing unpartitioned
spec. Supply each key explicitly. Use `null` to match null values, including
null parent structs. See which
[delete formats](feature-status.md#row-changes-and-delete-formats) each table
version reads and writes.

For prewritten v2 delete files, supply the physical record count. Sort
position delete entries by file path, then by zero-based row position.
The importer validates that order and derives the referenced data file for
single-file deletes. If a position delete's data sequence number is lower
than any target file's data sequence number, the entire import fails. This
also applies to sequences inherited during a rewrite. Equal sequences are
valid, including for data and deletes added in the same commit.

Imported v2 equality deletes are recorded as unsorted.
Use `deletePositions()` or `deleteEqual()` to generate delete files with
column metrics.

### Replace data files safely

For v2 data-file rewrites, pass the snapshot you used to prepare the files as
`validateFromSnapshot`. The rewrite checks for applicable deletes after that
snapshot. Use `expectedSnapshotId` to require an exact branch head. By default,
the rewrite checks the branch history back to its first snapshot. Set
`dataSequenceNumber` on the rewrite options for replacement data files, and on
each replacement delete descriptor to assign its sequence explicitly.

After snapshot expiration, use a retained planning snapshot as
`validateFromSnapshot`, or set `expectedSnapshotId` to pin the rewrite to a
specific branch head.

In v2 and v3, `rewriteFiles()` verifies that the replacement preserves visible
rows after applying deletes. In v3, it also verifies assigned row lineage. For
a trusted rewrite job that already checks row equivalence, pass
`{ trustRewrittenRows: true, validateFromSnapshot: planningSnapshotId }`.
The rewrite checks for new deletes on the replaced files after the planning
snapshot. Use `removeFiles()` to remove visible rows by file.

### Register a deletion vector

When registering a prewritten deletion vector, put the matching data-file
path in the Puffin footer's `referenced-data-file` field. The draft v4 layout
also accepts a path relative to the table location.

### Change schema and table settings

Call `updateSchema()`, `updatePartitionSpec()`, and `updateProperties()` on a
table loaded from a REST, SQLite, or PostgreSQL catalog. Each method returns
the updated table handle. Use `table.updateSortOrder(fields)` on a local
table or `catalog.updateSortOrder(id, fields)` with REST to change ordering.
Use an editor callback with `updateSchema()` to apply multiple edits
in one commit. Field IDs identify columns across renames and projections.
A custom v3 partition or sort transform needs a deterministic
`transformResolver` when a write evaluates it.
Use paths such as `items.element` and `attributes.value` to promote list
elements and map values or make them optional. Use a nonnegative decimal scale
in schemas you create or update for v2 tables.

Pass the complete desired partition spec to `updatePartitionSpec()`. This
keeps region partitioning and adds a day transform:

```ts
import { day, identity } from 'iceberg-typescript/metadata';

const partitioned = await table.updatePartitionSpec([
  identity('region'),
  day('occurred_at', 'occurred_day'),
]);
```

Helpers resolve column names against the current schema. You can also pass
Iceberg partition fields with `source-id`, `name`, and `transform` directly.
Matching fields retain their partition field IDs. Writes through `partitioned`
use the new spec. Existing files remain readable with their original specs.

After another handle or client changes the schema, reload the table or call
`refresh()` before scanning with a newly added or renamed column. `refresh()`
returns a new handle, so use that handle for the scan:

```ts
const latest = await table.refresh();
for await (const row of latest.scan({ columns: ['new_column'] })) {
  console.log(row.new_column);
}
```

If you changed the schema with `updateSchema()`, scan with the updated handle
that method returns.

In v3 and later, use `edit.updateColumnDefault(column, value)` to set a default
for future writes. Pass `null` to clear the write default. Existing rows retain
their values.

### Publish a transaction

A local `transaction()` publishes several operations in one metadata commit.
Await each operation and read through `tx.table` to see the latest staged state.
SQL catalogs accept multiple table identifiers and expose the latest staged
state through `tx.table(id)`.

REST transactions start with `catalog.transaction(id, work)` or
`catalog.transaction(ids, work)`. Call write operations on `tx` for one table or
`tx.table(id)` in a batch. Multi-table commits use server support. Use
`createTransaction()` or `replaceTransaction()` to publish an initial or
replacement set of rows with the table metadata. Call
`tx.cherryPick(snapshotId, options)` to publish a staged snapshot within the
transaction; append changes can be replayed on the transaction's current branch
head.

To bound receipt checks separately from staging and publishing, pass a
`verificationSignal` function in the third argument to `catalog.transaction`.
The function runs when verification begins. Return the same signal for each
table to share a deadline. The table's commit status policy still applies.
An unresolved receipt yields `COMMIT_STATE_UNKNOWN` and keeps staged files
available for reconciliation.

REST catalog implementations receive `MetastoreTableMetadataTransactionEntry`
values in `commitTableMetadataTransaction()`. A change entry includes new table
metadata. A check entry includes a table identifier and the metadata location
observed while evaluating transaction requirements. Apply every entry in the
same database transaction. Check entries verify the observed metadata pointer
and leave it intact. All metadata changes publish together. This
keeps snapshot assertions valid across multi-table updates.

Use `onProgress` to follow a long write and `signal` to cancel it. If you
cancel before publication starts, the writer cleans up its staged files once
it confirms ownership. During publication, it checks the outcome before
cleaning up so a published snapshot can still use its files. If the status is
unclear, leave the staged files in place, reload the table, and check whether
the change is visible before retrying.

Use `onTiming` on a snapshot write to measure its stages.

```ts
await table.append(rows, {
  onTiming({ stage, durationMs, outcome }) {
    console.log(stage, durationMs, outcome);
  },
});
```

The stages are `data-files`, `manifest-prepare`, `manifest-write`, and `commit`.
Each attempt reports its elapsed wall time and outcome. Stages can overlap,
especially for local writes. A local commit can include manifest persistence.
REST commit timing covers the catalog request. Reporting is best-effort, and
asynchronous reporters run independently of publication. In a transaction, pass
`onTiming` to each snapshot operation to observe its staging work.

### Retry a write

`retries` sets the number of extra commit attempts. If an operation accepts
this option, `retries: 0` disables commit retries. An explicit count takes
precedence over `commit.retry.num-retries`. Append, predicate deletes, direct
file overwrites, merges, deletes, local updates, and compaction default to four
retries. Commit retry
waits use jittered exponential backoff with a 100 ms minimum, capped at
60 seconds. With four default retries, the largest possible waits are 200 ms,
400 ms, 800 ms, and 1.6 seconds; increasing the retry count can reach the
60-second ceiling. `commit.retry.total-timeout-ms` defaults to 30 minutes. Set
`commit.retry.num-retries`, `commit.retry.min-wait-ms`,
`commit.retry.max-wait-ms`, and `commit.retry.total-timeout-ms` to tune the
retry policy.

These operations retry a conflict only when the changed files are disjoint
from the prepared operation. Predicate deletes can rebase a prepared change
when it is still valid. With `conflict: 'delete-latest'`, they can evaluate
the predicate against a newer snapshot. `LocalTable.updateWhere()` rebases a
prepared update when concurrent changes are disjoint. A table returned by
a SQL catalog uses the same local behavior. `RestTable.updateWhere()` re-plans
the update against the latest snapshot after a conflict and defaults to four
retries. The per-call `retries` option takes precedence over the
`commit.retry.num-retries` table property.

REST transport retries have a separate limit.
`rest.client.max-retries` defaults to five retries for eligible temporary
failures. It applies to reads and to mutations protected by an idempotency key.
If a commit's outcome is unknown, check the table before retrying.
[Handle errors](#handle-errors)

## Table maintenance

Run maintenance on a writable table handle. With a REST catalog, call the
corresponding method on the catalog and pass the table identifier first.

### Manage snapshots and references

Create a branch or tag with `createRef()` or `setRef()`. For a REST catalog,
pass `maxRefAgeMs`, `minSnapshotsToKeep`, and `maxSnapshotAgeMs` in the
`createRef()` options to commit retention settings with the new reference.
To write to a named branch, pass `branch` to a write that supports it. Use
`fastForwardBranch()` to move a branch to a descendant of its current snapshot.

To review an append or partition replacement before publishing it, set
`stageOnly: true`. Scan the resulting snapshot by ID, then publish it with
`cherryPick()`. Pass `{ branch: 'audit' }` to publish the staged changes on a
named branch.

`rollback()` moves the current snapshot to an ancestor. `rollbackToTime()`
selects the latest ancestor strictly before the given time.
`setCurrentSnapshot()` can select any retained snapshot. To inspect history
with your references in place, scan a specific snapshot. [Snapshot scans]

### Rewrite files and manifests

- **`planCompaction()`**. Preview groups, input sizes, and eligible deletes
  before writing.
- **`compact()`**. Rewrite data files under the output partition spec and sort
  order. It applies deletes and preserves existing v3 lineage. A compaction
  commit creates a snapshot with its own summary. To recover checkpoints,
  follow the branch's `parent-snapshot-id` chain to the checkpoint summary, or
  save the checkpoint in table properties with the data commit. Retain the
  snapshots needed for recovery.

- **`rewritePositionDeleteFiles()`**. Consolidate v2 position deletes or migrate
  legacy position deletes to Puffin deletion vectors after a v3 upgrade.
- **`convertEqualityDeletes()`**. Convert equality delete files into Puffin
  deletion vectors on a v3 or v4 branch while retaining the base data files.
  Pass `paths` to select equality delete files or `branch` to select a branch.
- **`finalizeV4Upgrade()`**. On a writable local or SQL table, convert
  inherited deletes to colocated deletion vectors and publish a native v4
  branch head. For REST, call `catalog.finalizeV4Upgrade(id, options)` and
  configure `metadataLocationGuard`. The operation preserves data files, row
  lineage, and historical snapshots, and publishes its maintenance snapshots
  in one metadata commit. Pass `branch` to finalize a branch other than `main`.
- **`repairFileMetrics()`**. Preview corrections to record counts and file sizes.
  Pass `repairColumnMetrics: true` to include supported Parquet and ORC
  metrics. Apply with `dryRun: false` and use the preview's `snapshotId` as
  `expectedSnapshotId` to apply to the inspected snapshot. The report lists
  changed entries and skipped files. The returned `table` holds the result.
  V4 row count repairs verify attached column file counts and deletion vector
  positions before applying the correction.
- **`rewriteManifests()`**. Consolidate live manifest entries by partition spec.
  Select data, deletes, or both with `content`. Set `skipIfOptimal: true` to
  retain clean manifests when every merge with a compatible neighbor would
  exceed the target size. Neighbors must share the same content and spec.
  If all selected manifests are retained, the current snapshot is unchanged.
  Explicit clustering,
  statistics refreshes, encryption settings, and snapshot annotations still
  run the rewrite. Omit the option to rewrite for metadata repair.
- **`removeDanglingDeletes()`**. Clean up unused delete entries on the
  selected branch. Older snapshots keep their references.

Pass the preview's `snapshotId` as `expectedSnapshotId` when running compaction
based on a plan. Use `paths` for explicit input files or `selection.rewriteAll`
for a full rewrite. Set `targetFileSizeBytes` to override the table's
`write.target-file-size-bytes` property for that run. Partial progress
publishes groups in separate commits. A
`PartialCompactionError` reports work already committed.

For v1–v3 UUID equality filters across TypeScript and Java 1.12, run
`rewriteManifests({ content: 'all' })` on each branch you want to repair.
This publishes compatible manifest statistics. Use `compact({ paths })` to
rewrite older Parquet data files with UUID columns so their row-group
statistics also work with Java. When both data and delete files need a
rewrite, use `compact({ selection: { rewriteAll: true } })` to apply deletes
while rewriting the data. Run ordered UUID filters in the same engine when
you need consistent ordering.

#### Distributed compaction

Use `planCompaction()` to create work for a queue or worker pool. Send the plan
as a string with `serializeCompactionPlan()`; workers restore it with
`parseCompactionPlan()`, then call `executeCompactionGroup(plan, groupId)` on a
table opened at the planned metadata. When `metadataLocation` is present, open
that metadata file with `IcebergTable.fromMetadata()`, passing the metadata
location and a write-capable `workerFileIO`. Workers return
`serializeCompactionGroupResult()` payloads, which the coordinator restores
with `parseCompactionGroupResult()` and submits together to
`commitDistributedCompaction()`:

```ts
import {
  commitDistributedCompaction,
  parseCompactionGroupResult,
  parseCompactionPlan,
  serializeCompactionGroupResult,
  serializeCompactionPlan,
} from 'iceberg-typescript/maintenance/distributed';

const plan = await coordinator.planCompaction();
const planPayload = serializeCompactionPlan(plan);

// Queue messages carry { plan: planPayload, groupId } to worker processes.
const resultPayloads = await queue.runCompactionGroups(plan.groups, async (
  group,
) => {
  const workerPlan = parseCompactionPlan(planPayload);
  const result = await workerTable.executeCompactionGroup(
    workerPlan,
    group.id,
    workerOptions,
  );
  return serializeCompactionGroupResult(result);
});

const results = resultPayloads.map(parseCompactionGroupResult);
await commitDistributedCompaction(coordinator, plan, results);
```

The queue methods in the example are application code. The transport format
preserves 64-bit integers, statistics maps, and byte arrays in file descriptors.
The plan records the table identity, planned snapshot, and metadata location
when available. Workers validate that context before writing. The coordinator
validates every group result and publishes all replacements in one snapshot.
Keep each result's `createdFiles` with queue state to manage worker outputs
across retries.

### Compute statistics

Preview partition counts with `computePartitionStatistics()`. Pass
`exact: true` to get exact counts with legacy row deletes. Use
`writePartitionStatistics()` to publish the results or
`registerPartitionStatistics()` to attach an existing file to a retained
snapshot. Read the registered results with `readPartitionStatistics()` or
project and filter them with `scanPartitionStatistics()`.

Use `writeTableStatistics()` to register Puffin blobs for a snapshot. Pass
Iceberg field IDs with each blob. `readTableStatistics()` opens the first
statistics file registered for the selected snapshot. Pass `{ path }` to
choose a specific file when the snapshot has several. Use `maxBlobBytes` or
`maxFooterBytes` to override decoded size budgets
for an individual write. `encodePuffin()` accepts the same options. Use
`writeDistinctValueStatistics()` to compute and publish compact Theta
sketches for scalar fields. These sketches can inform advisory scan estimates.
For Iceberg Java 1.12.0 consumers, use an uncompressed footer and choose
uncompressed or Zstandard blobs. TypeScript also supports LZ4 blobs and
LZ4-compressed footers as defined by the Puffin format.
Use `PuffinFile.readDeletionVector(index)` for a decoded bitmap.
`openPuffin()` validates deletion-vector descriptors at open time, and
both blob readers validate the payload when accessed.
[Puffin format](https://iceberg.apache.org/puffin-spec/)

### Bound metadata storage for continuous ingestion

For local tables, enable cleanup at creation or update the table properties.
This example keeps the current metadata file and five tracked previous versions.

```ts
table = await table.updateProperties({
  'write.metadata.delete-after-commit.enabled': 'true',
  'write.metadata.previous-versions-max': '5',
});
const { fileCount, bytes, versions } = await table.metadataFileStats();
```

Automatic deletion is opt-in. The default history limit is 100 previous versions.
The inventory includes older numbered files already outside the tracked history.
Use the orphan preview below to review those files. Snapshot retention controls
time travel separately. For local expiration, `expireSnapshotsWithStats(options)`
returns the updated `table`, the number of `expiredSnapshots` and the number of
successful snapshot file deletions in `deletedFiles`. Staged transactions defer
deletion until publication. Use `rewriteManifests({ rewriteIf })` to select
manifests for consolidation while retaining other manifests.

### Expire snapshots and clean up

1. Preview retention with `planSnapshotExpiration()`. Account for branches,
   tags, and the snapshots readers still need.
2. Run `expireSnapshots()` to commit the retention changes. Local, SQL catalog,
   and REST expiration preserve files by default with `cleanupLevel: 'none'`.
   Select `'metadata-only'` to reclaim expired manifest and statistics files
   or `'all'` to also reclaim eligible data and delete files. File cleanup
   requires `gc.enabled=true` and writable storage access. Set
   `cleanExpiredMetadata: true` to prune schema and partition-spec definitions
   unused by retained snapshots. REST expiration refreshes metadata
   and replans after commit conflicts.
3. Preview unreferenced files with `removeOrphanFiles()`. The default is a dry
   run with a three-day age cutoff. Review the candidates and choose a cutoff
   that gives active writers time to publish. To remove the files, enable
   garbage collection, use storage with conditional deletion, and set
   `dryRun: false`. For catalog-managed tables, set `trustedLocation` to a
   table directory or storage prefix you've authorized for cleanup. A directly
   opened local table defaults to the directory from `LocalTable.open()` or
   `LocalTable.create()`.

Directly opened local tables coordinate orphan deletion with zero-copy file
imports across processes on the same host. Each deletion batch checks the
table version. Imports check file identities again at publication, including
the final commit of a transaction. Retry a cleanup after a commit conflict.
If an import reports `FILE_PRECONDITION_FAILED`, verify the source files and
prepare fresh descriptors. For catalog-managed tables and mixed writer
versions, schedule cleanup and historical imports in separate windows.

Local metadata recovery reclaims temporary files when it can confirm that
their creating process has exited. It preserves active writes and completes
pending publication claims.

`catalog.dropTable(id)` removes the catalog entry and keeps the files.
Pass `{ purge: true }` to request a purge. SQL catalogs also accept encryption
options with the purge request.

Snapshot expiration and orphan removal protect files referenced by retained
snapshots.
[Iceberg snapshot retention]

## Standalone file codecs

Import a codec to work with a standalone file. Each server entry point
includes TypeScript types.

- **`iceberg-typescript/parquet`**. `decodeParquet`, `decodeParquetFile`,
  `decodeParquetFileRows`, `encodeParquet`
- **`iceberg-typescript/orc`**. `decodeOrc`, `decodeOrcFile`,
  `encodeEncryptedOrc`
- **`iceberg-typescript/avro`**. `decodeAvro`, `decodeAvroFile`, `decodeRows`,
  `encodeRows`. Pass `{ maxCollectionItems }` in the options object to set the
  per-record collection budget.

Parquet, ORC, and Avro check projected column types before yielding rows.
Iceberg promotions such as `int` to `long` work across all three formats.
If the types differ in an incompatible way, the reader reports
`INVALID_ARGUMENT` with the column's name, field ID, and both types.
Table scans also include the file path.

Use the [table API](#open-a-table) when you need Iceberg snapshots, deletes, or
catalog-backed commits.

For raw bytes, import the portable Zstandard compressor from
`iceberg-typescript/zstd` on the server, in browsers, or in workers.

```ts
import { compressZstd } from 'iceberg-typescript/zstd';

const frame = compressZstd(new TextEncoder().encode('example input'));
```

`compressZstd(bytes, level?)` takes a `Uint8Array` and returns one Zstandard
frame as a `Uint8Array`. It runs synchronously in memory. The default
compression level is 3. Match searches get deeper at levels 3, 6, and 10.
Levels −131072 through 0 write raw blocks.

`decodeAvroFile()`, `decodeOrcFile()`, and `decodeParquetFile()` stream
rows from a `RangeFile` whose reads return `Uint8Array` or Node.js `Buffer`
values.
`decodeParquetFileRows()` returns the requested rows as an array and holds
them in memory.

### Read byte ranges from one file

`openRangeSource` binds a `FileIO` to one location. Pass its result directly
to a reader that uses `size` and `readRange(offset, length, signal?)`.
Use an immutable location throughout the read. Supply `{ size: length }`
with a known `bigint` length or let the source query `io.size` once.

```js
import { localFileIO, openRangeSource } from 'iceberg-typescript/storage';

const source = await openRangeSource(localFileIO, 'orders.parquet');
const header = await source.readRange(0, 4);
```

Pass `{ signal }` when opening to cancel the whole operation, or a signal
to one read to stop just that range. The caller owns the underlying FileIO.

### Filter a single Parquet file

`decodeParquet()`, `decodeParquetFile()` and `decodeParquetFileRows()` accept
`where`, `columns` and `limit` as options. Use the same predicate syntax as
a table scan. For example, given a range source and an Iceberg schema with
`id` and `message` fields, read the first ten matching messages.

```ts
import { Expressions } from 'iceberg-typescript/expressions';
import { decodeParquetFileRows } from 'iceberg-typescript/parquet';

const messages = await decodeParquetFileRows(file, schema, {
  where: Expressions.and(
    Expressions.greaterThanOrEqual('id', 1000n),
    Expressions.notNull('message'),
  ),
  columns: ['message'],
  limit: 10,
});
```

Include filter fields in the supplied schema, even when omitting them from
`columns`. The reader resolves fields by ID, skips nonmatching row groups
and indexed pages when possible, and evaluates the predicate before counting
matches toward `limit`. A zero limit skips file reads. By default, rows include every
field in the supplied schema. Use `columns` to select a subset.

Use `where` and `columns` separately from low-level schema resolution,
pruning, filter, decimal coefficient and variant projection hooks. For
snapshot visibility and delete files, use the table scan API.

## Handle errors

In a `catch` block, call `getIcebergErrorCode(error)` to choose what to do
next. Import it with `IcebergError` and `IcebergErrorCode` from the root
package or `iceberg-typescript/web`.

Library errors store the category in `.icebergCode`. For more detail, check
`.cause`, the HTTP status, the provider's `.code`, or pending cleanup paths.
Use a default case for callback, cancellation, and runtime errors.

- `COMMIT_CONFLICT`. Refresh and revalidate the operation before retrying.
- `COMMIT_BASE_REPLACED`. Reopen the object and rebuild the operation
  against its new identity.
- `COMMIT_STATE_UNKNOWN`. Confirm the outcome before retrying or deleting
  staged files.
- `CATALOG_NOT_FOUND` and `CATALOG_ALREADY_EXISTS`. Check the catalog
  identifier and the intended operation.
- `NAMESPACE_NOT_EMPTY`. Move or remove the contents before dropping it.
- `INVALID_ARGUMENT`, `INVALID_OPERATION`, and `UNSUPPORTED_FEATURE`.
  Check the inputs, table state, or feature support.
- `INVALID_METADATA`, `CORRUPT_DATA`, and `INVALID_RESPONSE`. Check the
  stored metadata, file bytes, or service response indicated by the error.
- `FILE_WRITE_STATE_UNKNOWN`. Check the object before retrying or cleaning
  up the write.
- `FILE_NOT_FOUND`, `FILE_ALREADY_EXISTS`, and `FILE_PRECONDITION_FAILED`.
  Check the path and the expected object state before proceeding.
- `AUTHENTICATION_FAILED` and `ACCESS_DENIED`. Check credentials and
  permissions.
- `THROTTLED`, `SERVICE_UNAVAILABLE`, `TIMEOUT`, `IO_FAILURE`, and
  `REST_FAILURE`. Inspect the status or cause and use the operation's retry
  policy.
- `DATA_SIZE_LIMIT` and `ENCRYPTION_FAILED`. Check file or batch limits
  and the encryption configuration. For measured reads,
  `isIcebergReadLimitError(error)` exposes `resource`, `actual`, `limit`, and
  `unit`. For configurable budgets, `error.limitName` identifies the
  `ReadLimits` key, such as `parquetFooterBytes`. Internal ceilings can
  leave it `undefined`. Use `resource` for display or pass a resource name to
  the guard to narrow further. Import the guard from `iceberg-typescript`
  or `iceberg-typescript/errors`.
- `PARTIAL_COMPACTION`, `SNAPSHOT_CLEANUP_INCOMPLETE`, `PURGE_INCOMPLETE`,
  `ORPHAN_CLEANUP_INCOMPLETE`, and `FILE_DELETE_INCOMPLETE`. Use the
  progress fields and child errors to resume unfinished work.
- `INTERNAL_ERROR`. Record the error and cause for diagnosis.

### Troubleshoot common failures

**Check scan access after a 401 or 403.** Try
`catalog.loadTableMetadata(id)` and identify the responding service in the error
or cause. A catalog response points to the catalog token or table grants.
For an object storage response, check that the credentials cover the file's
prefix and allow object reads. If the catalog vends credentials, match the
catalog's access delegation mode and the storage adapter to the table's URIs.
[REST configuration](configuration.md#rest-catalog) ·
[File I/O configuration](configuration.md#file-io)

**Choose a scan planning mode.** Start with `catalog.scan(id, options)`
and let it choose a mode from the catalog's capabilities. Client planning
needs access to the manifests. Server planning requires catalog endpoints
and storage access for the returned data files. If the table requires
server planning, use the catalog scan API and keep that mode. When server
planning is optional, try `planning: 'client'` if you can read the manifests.
[Plan scans](#plan-scans)

**A write reports `COMMIT_STATE_UNKNOWN`.** Keep staged files in place and
reopen the table through the same catalog or local directory. Inspect the
intended branch and its snapshot history for the attempted write. Check
for its snapshot ID or file paths when available, since a later commit may
already be the branch head. Retry only after confirming that the write remains
unpublished. If the outcome remains unclear, keep the files for investigation.
For `FILE_WRITE_STATE_UNKNOWN`, first check the object at the reported path.

[API reference]: https://lakehouse-typescript.github.io/iceberg-typescript/
[Quickstart]: ../README.md#quickstart
[Snapshot scans]: #read-rows
[Iceberg snapshot retention]:
https://iceberg.apache.org/spec/#snapshot-retention-policy
[draft v4 scan planning]: feature-status.md#scan-planning
[Iceberg partition transforms]:
https://iceberg.apache.org/spec/#partition-transforms
