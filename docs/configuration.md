# Configuration

[Project overview](../README.md) · [Quick start](../README.md#quickstart) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

Iceberg data and metadata live in a warehouse. A warehouse is the storage
location for table files. On your machine, you can open a table directory
directly. Use a catalog to find tables by name or share them with other apps.

When bundling a Node.js app, keep `iceberg-typescript` as an installed runtime
dependency. For esbuild, use `external: ['iceberg-typescript']`.

On this page

- [Use a local directory](#directory-backed-tables)
- [Connect to SQLite or PostgreSQL](#sqlite-and-postgresql-catalogs)
- [Connect to a REST catalog](#rest-catalog)
- [Configure file storage](#file-io)
- [Set up a browser or Worker](#browsers-and-cloudflare-workers)
- [Set table properties](#table-properties)
- [Set up encryption](#encryption)

## Directory-backed tables

Local tables use `durability: 'sync'` by default. This flushes file contents
and, where supported, directory entries. On Windows, it flushes file contents.
Choose `durability: 'buffered'` to let the operating system handle flushing.
Both modes close files before publishing metadata.

In Deno, grant the app read and write access to the warehouse directory.
[Deno permissions]

## SQLite and PostgreSQL catalogs

### SQLite

Choose a SQLite database file for the catalog and a warehouse directory for
the Iceberg tables. Give each app or tool that uses the catalog access to
both paths.

```ts
import { SQLiteCatalog } from 'iceberg-typescript/catalog-sql';

const catalog = await SQLiteCatalog.open('catalog.db', {
  warehouse: './warehouse',
  name: 'iceberg',
});
```

Call `catalog.close()` when you're done with the SQLite catalog.

For an S3 warehouse, pass an S3 FileIO adapter to the catalog. The catalog
stores table pointers in SQLite and table files in S3.

```ts
import { SQLiteCatalog } from 'iceberg-typescript/catalog-sql';
import { createS3FileIO } from 'iceberg-typescript/s3';

const fileIO = createS3FileIO({ region: 'us-east-1' });
const catalog = await SQLiteCatalog.open('catalog.db', {
  warehouse: 's3://my-bucket/warehouse',
  fileIO,
});
try {
  await catalog.createNamespace(['analytics']);
} finally {
  await catalog.close();
  fileIO.destroy();
}
```

File-backed catalogs use write-ahead log (WAL) mode. `busyTimeoutMs` defaults
to `0` for writes. Set a positive value to wait for another writer before
reporting a conflict. Opening a catalog waits up to 1,000 ms for initialization
by default. Set `busyTimeoutMs` to choose the opening wait as well.

### PostgreSQL

For PostgreSQL, install `pg` alongside `iceberg-typescript`. Set
`DATABASE_URL` to a disposable database connection string. The database
role needs permission to create catalog tables, and the app needs write
access to the warehouse directory.

Save this as `postgres.mjs` in a scratch app and run `node postgres.mjs`.
Use a fresh database or a fresh catalog name for each run.

```js
import { resolve } from 'node:path';
import { Pool } from 'pg';
import { PostgreSQLCatalog } from 'iceberg-typescript/catalog-sql';

const connectionString = process.env.DATABASE_URL;
if (!connectionString) throw new Error('Set DATABASE_URL');

const pool = new Pool({ connectionString });
const id = { namespace: ['sales'], name: 'orders' };
try {
  const catalog = await PostgreSQLCatalog.open(pool, {
    warehouse: resolve('warehouse'),
    name: 'iceberg-example',
  });
  await catalog.createNamespace(id.namespace);
  const schema = {
    type: 'struct',
    'schema-id': 0,
    fields: [{ id: 1, name: 'id', type: 'long', required: true }],
  };
  const table = await catalog.createTable(id, schema);
  await table.append([{ id: 9_007_199_254_740_993n }]);

  const current = await catalog.loadTable(id);
  for await (const row of current.scan()) {
    console.log(String(row.id));
  }
} finally {
  await pool.end();
}
```

The scan prints `9007199254740993` and leaves the table available in the
catalog.

When sharing a JDBC catalog with Java, use the same catalog name and a warehouse
location both clients can access. Existing JDBC v0 and v1 schemas keep their
layout. Pass `fileIO` with a writable adapter to use an object storage
warehouse. Use JDBC schema v1 for views.

Use `dropTable(id)` to remove a table's catalog entry. Pass `{ purge: true }`
to remove its reachable files as well. For a table you're keeping, you can
reclaim space by cleaning up snapshots.
[Snapshot cleanup guide]

To clean up old metadata after a commit, set
`write.metadata.delete-after-commit.enabled` to `true`.

A PostgreSQL catalog queues remote cleanup when its `fileIO` supports listing
and conditional deletion. By default, it drains the queue after publication,
outside the table lock. Set `remoteMetadataCleanup: 'managed'` to let a
maintenance job drain the queue. SQLite uses the same option to enable its
queue.

The cleanup claim protocol coordinates writers that use the TypeScript
catalog methods. If Java JDBC clients also write to the catalog, use a
maintenance schedule that works with those clients. With `initialize: false`,
create `iceberg_metadata_cleanup` before opening a PostgreSQL catalog whose
`fileIO` supports remote cleanup.

Call `catalog.runMetadataCleanup({ limit: 100 })` from a maintenance job.
Each call handles the queue for that catalog name. It uses the catalog's
`fileIO` to check metadata references across the database or schema. Give the
adapter access to those metadata files, object listings, and conditional
deletion.

The result lists deleted, skipped, and deferred objects, plus any failures.
Run the command again to process newly eligible files or resume interrupted
work. Retired paths stay reserved during cleanup. This lets each catalog
pointer keep referring to an immutable file.

### Recover a table in another namespace

Set `allowCrossNamespaceRegistration: true` when opening a SQLite or
PostgreSQL catalog for a shared warehouse. Call `unregisterTable()` on the
source table and pass its returned `metadataLocation` to `registerTable()`
with the destination identifier. The catalog uses the unregistration record
to verify the source table and preserves its metadata pointer and data files.
The catalog saves the approved storage placement for later reads and writes.
With the option enabled, `renameTable()` also moves an active table to a new
namespace in the same warehouse while preserving its metadata pointer.

## REST catalog

Connect with `RestCatalog.connect(endpoint, options)`. Use HTTPS for bearer
authentication with a remote endpoint. HTTP is supported for local loopback
development.
Pass `warehouse` if your server expects a warehouse identifier. Pass `token`
for bearer authentication, or set `oauth2` with `tokenUrl`, `clientId`, and
`clientSecret` for a managed session. You can also use OAuth2 token exchange.

Use the [REST catalog quickstarts](rest-catalogs.md) for Polaris, Project
Nessie, Gravitino, and Lakekeeper.
For managed catalogs, use the [cloud quickstarts](cloud-catalogs.md).

Use `connectGlueCatalog()` from `iceberg-typescript/glue` for an AWS Glue
catalog. Use `connectBasinCatalog()` from `iceberg-typescript/basin` to request
vended R2 credentials from Basin. Both return a `RestCatalog` instance.

In Deno, grant network access to the catalog and storage hosts you use.

### Authentication and retries

Managed OAuth2 sessions can refresh once after a bare Bearer 401. A valid
catalog idempotency key lets the client safely replay a mutation.

REST table-property updates retry commit conflicts up to four times by default,
with randomized waits capped at one minute. Set `commit.retry.num-retries` and
`commit.retry.max-wait-ms` to tune the retry count and wait ceiling. Use `0` for
a single attempt.

For full loads and automatic scan planning, the client can fall back to the
REST default if the catalog expects it. Use `snapshots: 'refs'` when your
catalog supports the optional snapshot query.

Server-side catalog requests identify the library in `User-Agent`. To include
your application's product token, supply it in the connection's `headers`.
Browser requests use the browser-managed header by default.

### Scan planning

By default, the client chooses a planning mode based on what the catalog
supports. Set `planning: 'client'` to read manifests in your app, or
`planning: 'server'` to require the catalog to plan the scan.
[REST lineage requirements](feature-status.md#catalog-support)

### Storage credentials and request signing

When the catalog supplies temporary credentials for object storage, set
`accessDelegation: 'vended-credentials'`. Built-in cloud adapters match the
credentials to the storage path and refresh them through the catalog when
supported. A custom `fileIO(table, context)` callback can use
`context.loadCredentials()` or `context.signStorageRequest()`. For remote
signing, use `accessDelegation: 'remote-signing'` with the S3 adapter. Pass
`false` to omit the header for client-managed storage. For server-specific
values, set the raw `X-Iceberg-Access-Delegation` header.
[Iceberg REST protocol]

## File I/O

A `FileIO` adapter reads and writes table files. On Node.js, Bun, and Deno,
use the built-in adapters below.

| Storage | Adapter | REST option |
| --- | --- | --- |
| Local filesystem | `localFileIO` | `allowLocalFileIO: true` |
| Amazon S3 | `createS3FileIO()` | `s3` |
| Cloudflare R2 via S3 | `createR2FileIO()` | Custom `fileIO` |
| Google Cloud Storage | `createGcsFileIO()` | `gcs` |
| Azure Blob Storage or ADLS | `createAzureFileIO()` | `azure` |

Install `@aws-sdk/client-s3` for the Amazon S3 adapter, Cloudflare R2 over S3,
and Basin's vended storage credentials. For S3 remote signing, also install
`@smithy/protocol-http`. Workers can access R2 through a binding using
`createR2BindingFileIO()`.

Set `kmsKeyName` on the GCS adapter to select the Cloud KMS key used for
new objects. REST connections also accept the `gcs.kms-key-name` catalog
property. Use the full key resource name.

For a trusted REST catalog that shares the application's filesystem, set
`allowLocalFileIO: true` to use the built-in local adapter. A custom
`fileIO` callback can supply its own storage policy.

`timeoutMs` limits the wait for response headers and the idle time between
chunks when downloading a GCS or Azure object. It also limits a successful
REST GET. For REST mutations, it sets the total request deadline. For S3, it
limits connection and socket inactivity. The S3 default is 30 seconds. Set
`s3.timeoutMs` to use a separate timeout for REST storage requests.

In browsers and Cloudflare Workers, pass a `fileIO` callback to REST to select
the storage adapter. Use `createHttpFileIO()` with authorized HTTP URLs or
`createR2BindingFileIO()` with a Worker R2 binding. The HTTP adapter uses the
supplied URL and request headers for authorization. For Azure or GCS, resolve
each cloud location to an authorized HTTPS URL for the requested method.
[Web storage setup](#browsers-and-cloudflare-workers)

On Node.js, `createHttpFileIO()` uses the Node HTTP agents for reads and
file sizes. Pass `fetch: (url, init) => fetch(url, init)` to route requests
through a configured Fetch dispatcher or Fetch instrumentation.

Use `createResolvingFileIO()` to route multiple location types through one
adapter. It selects a `FileIO` by URI scheme or an absolute local path. Native
absolute paths are passed unchanged, so literal `%`, `?`, and `#` characters
remain part of the filesystem path. Local `file:` strings follow Iceberg's
literal path convention. Convert a standard file URL with `fileURLToPath()`
when supplying a native path. Other URI locations use their storage provider's
path conventions. On a custom
`FileIO`, implement `readRange()` and `size()` so readers can request only the
bytes they need. Use the supplied abort signal to cancel pending reads.
Built-in local, S3, R2, GCS, and Azure adapters also provide
`getFileVersion()` so manifest-list reads can reuse parsed results while
confirming the object version stayed stable across the read. Custom adapters
can provide the same optional method.

The S3 adapter can confirm a write after a lost upload reply using object
metadata. Direct AWS connections use this by default. Set
`uploadRecovery: true` for a compatible endpoint or remote signer that
supports upload metadata and `HeadObject`, or `uploadRecovery: false` to
turn it off. An inconclusive probe surfaces `FILE_WRITE_STATE_UNKNOWN`.

To stream writes, implement `createWriter()` on `WritableFileIO`. Make the
object readable in `finish()`. Make `abort()` safe to call again and scope
its cleanup to resources that writer created.
Import `FileIO` and `WritableFileIO` from `iceberg-typescript/storage`.

## Browsers and Cloudflare Workers

Use `iceberg-typescript` in a browser or Worker to read and write a table
through a REST catalog. You need the catalog URL, an access token, and HTTP
access to the table files. The examples below read rows or append data.

Use a browser or Worker runtime with Web Crypto, `JSON.rawJSON`, and access to
source text in `JSON.parse`. Serve browser pages over HTTPS or use localhost
while you develop. The examples use an `analytics.events` table with a
required `long` field named `event_id`.

### Browser

Import `iceberg-typescript` in your bundler, as shown below. To load the ES
module directly, serve the package's `dist/web/bundle.js` and import its URL.

Allow your app's origin on the catalog and object storage. Give the page a
short-lived catalog token and keep OAuth client secrets on your backend.
Resolve cloud locations to authorized HTTPS URLs. For example, resolve
`gs://warehouse/data.parquet` or
`abfss://warehouse@account.dfs.core.windows.net/data.parquet` to URLs scoped
to the requested object and HTTP method.

```js
import { createHttpFileIO, RestCatalog } from "iceberg-typescript";

export async function* scanEvents({
  catalogUrl, token, warehouse, resolveAuthorizedFileUrl, signal,
}) {
  const io = createHttpFileIO({ resolve: resolveAuthorizedFileUrl, signal });
  const catalog = await RestCatalog.connect(catalogUrl, {
    token, warehouse, fileIO: () => io,
  });
  const id = { namespace: ["analytics"], name: "events" };
  yield* catalog.scan(id, { columns: ["event_id"], signal });
}
```

Save this as `events.mjs` and import `scanEvents` into your browser app.
Pass your catalog URL and the page's short-lived token, plus a warehouse
identifier when your catalog requires one. Iterate the returned rows and
pass an abort signal from your app's lifecycle. For Arrow batches, see
[Arrow scans](api.md#arrow-scans).

`resolveAuthorizedFileUrl` is your application's function for obtaining an HTTP
URL, such as a short-lived signed URL from a backend. Return the final URL for
the requested method. The default resolver fetches HTTP(S) file locations
directly.

- On the catalog, allow `X-Client-Version`. When using a bearer token, also
  allow `Authorization`. For appends, allow `Content-Type` on `POST` and
  `Idempotency-Key` if the catalog advertises idempotency.
- On object storage, enable `HEAD` for file sizes and `GET` for reads. Serve
  byte ranges as `206 Partial Content` with the original stored bytes. Expose
  `Content-Range`, `Content-Length`, and `Content-Encoding` through CORS, and
  use identity HTTP content encoding for range responses.

To write from the browser, set `writable: true` on the HTTP adapter. Enable
`PUT` with `If-None-Match: *` to create files while preserving existing
objects. Enable `DELETE` so the adapter can clean up after an unsuccessful
commit. Include both methods and their request headers in the CORS policy
and issue scoped credentials. Load the table handle, then call
`await table.append([{ event_id: 1n }], { format: 'parquet' })` and refresh the
handle to see its new snapshot.

The HTTP adapter can retry reads and conditional writes up to three times
after a transient error. It resolves a URL for each attempt. Set `retries: 0`
for a single attempt. A PUT precondition error still tells you to check the
object's state, including after a lost response. When the upload status is
unclear, an object can exist before the table references it.

### Query a browser table with SQL

Use `iceberg-sql` to query a REST table from your browser. Install both
packages in your application:

```sh
npm install iceberg-typescript iceberg-sql
```

The example assumes a REST catalog with an `analytics.events` table and a
`long` field named `event_id`. `resolveAuthorizedFileUrl` is your app's
function for asking a backend for a short-lived URL for each authorized file
request. It receives the table location and the `GET` or `HEAD` method, then
returns the URL from your backend.

```js
import { createHttpFileIO } from "iceberg-typescript";
import { RestCatalog } from "iceberg-typescript/rest";
import { icebergRestCatalog, SqlSession } from "iceberg-sql";

export async function queryEvents({
  catalogUrl, token, warehouse, resolveAuthorizedFileUrl, minEventId, signal,
}) {
  const io = createHttpFileIO({
    resolve: resolveAuthorizedFileUrl,
    signal,
  });
  const catalog = await RestCatalog.connect(catalogUrl, {
    token,
    warehouse,
    fileIO: () => io,
  });
  const sql = new SqlSession().attachCatalog(
    "lake",
    icebergRestCatalog(catalog),
    ["analytics"],
  );

  return sql.query(
    "SELECT event_id FROM lake.analytics.events " +
      "WHERE event_id >= $1 ORDER BY event_id LIMIT 100",
    { parameters: [minEventId], signal },
  );
}
```

Pass `minEventId` as a `bigint`, for example `1n`; Iceberg `long` values keep
their full 64-bit precision. The result's `rows` are arrays in the order of
the selected columns. `LIMIT` bounds the rows collected for a page. Pass an
`AbortSignal` from your page lifecycle to stop work when the view closes.

Give the page a short-lived, read-only catalog token and keep OAuth client
secrets on your backend. Configure CORS on the catalog for your app origin
and the `Authorization` and `X-Client-Version` headers. Configure object
storage for `HEAD` and `GET` requests, including the `Range` header. Expose
`Content-Range`, `Content-Length`, and `Content-Encoding`, and return range
reads as `206 Partial Content` with identity encoding. The browser setup above
covers file URL resolution and storage responses.

For a Node.js app that runs SQL against a first-party SQLite or PostgreSQL
catalog, see [SQL with a catalog](cli.md#query-with-sql).

### Cloudflare Workers

Add the R2 binding to your Wrangler configuration. Set `bucket_name` to the
bucket holding the table files.
[R2 bindings]

```json
{
  "r2_buckets": [{ "binding": "WAREHOUSE", "bucket_name": "iceberg-warehouse" }]
}
```

In the Worker, set `ICEBERG_PREFIX` to the bucket prefix in the table metadata,
including its final slash, such as `s3://iceberg-warehouse/`. The adapter
maps the rest of each location to a literal R2 object key. Set `CATALOG_URL`
and, when required, `CATALOG_WAREHOUSE`. Store `CATALOG_TOKEN` as a Worker
secret.

```js
import { createR2BindingFileIO, RestCatalog } from "iceberg-typescript";

export async function appendEvent(env, eventId) {
  const io = createR2BindingFileIO(env.WAREHOUSE, env.ICEBERG_PREFIX);
  const catalog = await RestCatalog.connect(env.CATALOG_URL, {
    token: env.CATALOG_TOKEN,
    warehouse: env.CATALOG_WAREHOUSE,
    fileIO: () => io,
  });
  const id = { namespace: ["analytics"], name: "events" };
  const table = await catalog.loadTable(id);
  await table.append([{ event_id: eventId }], { format: "parquet" });
}
```

Save this as `append-event.mjs` and call
`await appendEvent(env, 9_007_199_254_740_993n)` from an authorized Worker
handler. Start a browser scan to read the committed event. Use `bigint` for
Iceberg `long` values and decimal strings when sending them in JSON.

### Browser codecs and memory planning

Use the server entry point for filesystem tables, SQLite, PostgreSQL, and
direct Glue integration. In the web entry point, you can read Brotli Parquet
files. Choose a codec such as Snappy for Parquet writes. Zstandard reads
support frame windows up to 32 MiB. Both built-in web adapters stage each
output file in memory, so size the files for your runtime.

To build or verify the web bundle locally, see the [development guide].

## Table properties

Set properties when you create a table or call `updateProperties()`. Pass
values as strings and enter sizes in bytes.

- Choose a data file format with `write.format.default`. The default is
  `parquet`, with `avro` and `orc` also available.
- Choose the format for v2 position delete files and v2/v3 equality delete
  files with `write.delete.format.default`. It defaults to the data format.
- Set when writers roll over to a new data file with
  `write.target-file-size-bytes`. The default target is 512 MiB. One large
  row can take the file beyond the target.
- Set the rolling target for equality delete and v2 position delete files
  with `write.delete.target-file-size-bytes`. The default is 64 MiB.
- Set `write.avro.max-collection-items` to bound the total array items and map
  entries across one Avro data or delete record. The default is 1 million.
  Raise `avroCollectionItems` in `readLimits` when reading records beyond it.
- Set `write.puffin.max-blob-bytes` and `write.puffin.max-footer-bytes` to
  bound decoded sizes for deletion vectors and table statistics. Both
  default to 256 MiB. Use `puffinBlobBytes` and `puffinFooterBytes` in
  `readLimits` when reading larger blobs or footers.
- Choose `none`, `zlib`, `snappy`, `lz4`, or `zstd` for ORC writes with
  `write.orc.compression-codec`. The default is `zlib`.
- Set `write.orc.max-stream-bytes` to bound each uncompressed ORC stream
  or metadata section. It defaults to 256 MiB, matching the reader. The
  writer splits stripes when a stream exceeds the limit. If an individual
  row needs a higher limit, raise this property and the reader's
  `orcDecodedStreamBytes` together.
- Set `write.metadata.compression-codec` to `gzip` for Java-compatible
  compressed metadata. It defaults to `none`. Readers and writers support
  up to 256 MiB of decoded JSON per gzip metadata file. On a directory table,
  the commit that changes the property uses the previous codec. The next
  commit uses the new codec. Use a shared REST or JDBC catalog for
  concurrent Java and TypeScript writers.
- Set `write.metadata.delete-after-commit.enabled` to `true` to clean up
  versions that leave the tracked history after a local, SQLite, or
  PostgreSQL commit. The default is `false`. To clean up object storage
  through a SQL catalog, use a FileIO that lists and conditionally deletes.
- Choose how many older metadata versions to track with
  `write.metadata.previous-versions-max`. The default is 100.
- Use `write.delete.mode`, `write.update.mode`, and `write.merge.mode` to
  choose how to publish row changes. `copy-on-write` rewrites affected data
  files and is the default. Use `merge-on-read` on v2 or later to record
  deletes for rows that remain in their base files.
  [Delete format compatibility]
- Set the target weight for a scan task group with `read.split.target-size`.
  The default is 128 MiB.
- Set the minimum weight for opening a file with `read.split.open-file-cost`.
  The default is 4 MiB.
- Choose how many open task groups the planner considers when grouping files
  with `read.split.planning-lookback`. The default is 10.
- Set `write.parquet.page-version` to pick the Parquet data page version.
  The default is `v2`, and you can also choose `v1`.
- Set `write.parquet.max-decoded-page-bytes` and
  `write.parquet.max-page-values` to bound each Parquet data or dictionary
  page. The defaults are 256 MiB and 16,777,216 values. The writer splits
  data pages at row boundaries and switches oversized dictionaries to direct
  encoding. If a single row needs a higher limit, raise the corresponding
  writer property and `parquetDecodedPageBytes` or `parquetPageValues` in
  `readLimits`. Use `write.delete.parquet.*` to tune delete-file writes.

For Java ORC readers, see the
[timestamp compatibility note](feature-status.md#data-file-formats).
In Java's ORC reader, set `orc.proleptic.gregorian=true` to read dates before
the 1582 calendar cutover.

Integer and long partition truncation accepts every positive width from the
Iceberg spec, including `truncate[10]`. This is the default for v1 through v4
tables. Set `write.partition.truncate-mode=java-compatible` when you want the
power-of-two width checks used by the previous Java range compatibility mode.
Tables with `write.partition.truncate-mode=spec` continue to use spec widths.
TypeScript scans support historical specs.

For Java-compatible v1 `int` partitions and v1 and v2 `int` sort orders, use a
truncate width of at most 1,073,741,824. To change a v1 partition field, keep
the original field with a `void` transform and append the new partition
field. For a wider order, new files are written as unsorted. Use
`updateSortOrder()` to select a Java-compatible order for subsequent files.

Set `write.<format>.compression-codec` to choose a codec for Avro, Parquet, or
ORC. Parquet Brotli uses quality 4 by default. Set
`write.parquet.compression-level` to a quality from 0 through 11 to tune it.
Parquet also accepts per-leaf overrides for compression, encoding,
dictionaries, and statistics. Use Iceberg paths such as `details.code`,
`items.element`, and `lookup.value`. Use `write.metadata.metrics.default` or
`write.metadata.metrics.column.<path>` to choose manifest metrics.

Set `write.parquet.encoding.column.<path>` to `alp` to use the ALP encoding for
a `FLOAT` or `DOUBLE` leaf. ALP provides lossless floating-point storage.
Enable it only when your target readers support ALP.
[Iceberg table properties]

Use `maxRowsPerFile` for a row cap. Use
`partitionWriter: { mode: 'bounded', maxOpenFiles }` to adjust the number of
open partition files, eight by default. Select `mode: 'clustered'` when rows
already arrive grouped by partition. Use `sortedInput: true` when the input
already follows the table's sort order. For sorted output, ensure the writer supports
each default sort transform. Otherwise, ordinary writes can publish unsorted files.

## Encryption

For encrypted v3 tables, set `encryption.key-id` to the master key identifier.
Pass an `encryption` adapter with `unwrapKey` on reads and both `unwrapKey` and
`wrapKey` on writes. Import KMS adapters from
`iceberg-typescript/encryption`. AWS and GCP adapters take their SDK clients.
Use `createAzureKeyManagementClient(keyId => new CryptographyClient(keyId,
credential))` for Azure Key Vault. It defaults to RSA-OAEP-256. For Aliyun
KMS, pass the SDK client and its `EncryptRequest` and `DecryptRequest`
constructors to `createAliyunKeyManagementClient()`.

Parquet uses modular encryption. Avro, ORC, manifests, manifest lists, and
Puffin deletion vectors can use Iceberg's encrypted stream format. For native
ORC column encryption, supply reader or writer keys through the `orc` options.
When sharing encrypted tables across catalogs, keep the encryption metadata
with the table.
[Iceberg encryption](https://iceberg.apache.org/docs/latest/encryption/)

[Iceberg REST protocol]:
https://iceberg.apache.org/rest-catalog-spec/

[Iceberg table properties]:
https://iceberg.apache.org/docs/latest/configuration/

[Deno permissions]: https://docs.deno.com/runtime/fundamentals/security/

[R2 bindings]:
https://developers.cloudflare.com/r2/api/workers/workers-api-reference/

[development guide]: development.md#web-checks
[snapshot cleanup guide]: api.md#expire-snapshots-and-clean-up
[Delete format compatibility]: feature-status.md#row-changes-and-delete-formats
