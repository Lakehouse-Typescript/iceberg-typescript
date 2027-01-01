# Command line

[Project overview](../README.md) · [Quick start](../README.md#quickstart) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

Use Node.js 22.15 or later. Run `npm install iceberg-typescript` and then
`npx iceberg --help` in your project. For a one-off command, run
`npx --package=iceberg-typescript iceberg --help`.

For a machine-wide installation, run `npm install --global iceberg-typescript`.
The examples use `iceberg`. The aliases `iceberg-ts` and `iceberg-typescript`
select this implementation when several Iceberg tools share your PATH.

From a repository checkout, run `npm ci` and `npm run build`. Then use
`node dist/cli.js --help`, `bun dist/cli.js --help`, or
`deno run dist/cli.js --help` to see the commands. For Deno, allow access to
environment variables, files, and the network as needed.

```sh
iceberg --help
iceberg scan --help
iceberg info ./warehouse/events --json
iceberg files ./warehouse/events --snapshot 481376203
```

On this page

- [Connect to a table](#connect-to-a-table)
- [Query with SQL](#query-with-sql)
- [Run with read access](#run-with-read-access)
- [Read and write](#read-and-write)
- [Inspect and maintain](#inspect-and-maintain)

## Connect to a table

Pass a local table directory, a metadata JSON path, or a table name with a
catalog connection. A metadata JSON path opens that exact version as a
read-only table. For v4 metadata with a catalog-managed location, use
`--table-location`.

```sh
iceberg schema ./warehouse/events
iceberg snapshots ./warehouse/events/metadata/v2.metadata.json
iceberg --rest https://catalog.example list-namespaces
iceberg --sqlite ./catalog.db --warehouse ./warehouse list-tables db
```

### Configure REST access

Set `ICEBERG_REST_TOKEN` for bearer authentication. A REST profile can select
a different variable with `tokenEnv` and pass Iceberg REST connection
properties in `properties`. Use `--allow-local-io` for a trusted REST catalog
that serves metadata pointing to the local filesystem.

### Save a catalog profile

Use `--config` or `ICEBERG_CONFIG` to load a JSON file with named profiles.

```json
{
  "defaultCatalog": "warehouse",
  "catalogs": {
    "warehouse": {
      "uri": "https://catalog.example",
      "warehouse": "analytics",
      "tokenEnv": "ICEBERG_REST_TOKEN"
    },
    "dev": {
      "database": "./catalog.db",
      "warehouse": "./warehouse"
    }
  }
}
```

Pass `--catalog dev` to select the SQLite profile. If a namespace part contains
a dot, pass the namespace as a JSON array, such as `'["sales.eu","events"]'`.
For PostgreSQL and managed catalogs, pass `--catalog-module ./catalog.mjs`.
The module exports `connect({ settings, signal, fileIO })`, which returns
`{ catalog, close? }`.
`fileIO` is the adapter loaded by `--file-io-module`, when supplied. The module
exports a default FileIO object with a `read` method.
`list-tables`, `list-views`, and `list-functions` accept an optional namespace;
omit it to list objects at the catalog root when supported.

- **Local tables** support create, read, write, transactions, and maintenance.
- **Metadata JSON paths** support inspection and reads of a specific version.
- **SQLite and PostgreSQL catalogs** support table and namespace commands,
  SQL views, and queued metadata cleanup.
- **REST catalogs** support table and namespace commands. View, function, and
  multi-table transaction support depends on the server.

## Query with SQL

Use `iceberg-sql` with the SQLite or PostgreSQL catalog from
`iceberg-typescript/catalog-sql`. `icebergLocalCatalog()` connects catalog
tables to a SQL session, so SQL table creation and writes commit through your
catalog.
Install both packages in your application:

```sh
npm install iceberg-typescript iceberg-sql
```

### Use a SQLite or PostgreSQL catalog

Save this as `sql.mjs`. It creates a temporary SQLite catalog and warehouse,
creates a table, inserts a row, and reads it back.

```js
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { SQLiteCatalog } from 'iceberg-typescript/catalog-sql';
import { icebergLocalCatalog, SqlSession } from 'iceberg-sql';

const directory = await mkdtemp(join(tmpdir(), 'iceberg-sql-catalog-'));
const catalog = await SQLiteCatalog.open(join(directory, 'catalog.db'), {
  name: 'iceberg',
  warehouse: join(directory, 'warehouse'),
});
try {
  const sql = new SqlSession().attachCatalog(
    'lake', icebergLocalCatalog(catalog), ['analytics'],
  );
  await sql.execute('CREATE NAMESPACE IF NOT EXISTS lake.analytics');
  await sql.execute(
    'CREATE TABLE lake.analytics.events ' +
      '(event_id BIGINT, region STRING) USING ICEBERG',
  );
  await sql.execute(
    "INSERT INTO lake.analytics.events VALUES (1, 'eu')",
  );

  const { rows } = await sql.query(
    'SELECT event_id, region FROM lake.analytics.events',
  );
  console.log(rows);
} finally {
  catalog.close();
  await rm(directory, { recursive: true, force: true });
}
```

For PostgreSQL, use `PostgreSQLCatalog.open(pool, options)` with your `pg`
pool and pass the catalog to `icebergLocalCatalog()` in the same way. See the
[catalog guide](configuration.md#sqlite-and-postgresql-catalogs) for setup.

### Attach a REST catalog

For a remote REST catalog, connect with `RestCatalog` and adapt it with
`icebergRestCatalog()`. This also works with a REST server built using
`iceberg-typescript/server`. Save the example as `sql-rest.mjs`:

```js
import { env } from 'node:process';
import { stringifyIcebergJson } from 'iceberg-typescript';
import { RestCatalog } from 'iceberg-typescript/rest';
import { icebergRestCatalog, SqlSession } from 'iceberg-sql';

const query = process.argv.slice(2).join(' ');
const endpoint = env.ICEBERG_REST_URI;
const token = env.ICEBERG_REST_TOKEN;
const warehouse = env.ICEBERG_REST_WAREHOUSE;
if (!query || !endpoint || !token) {
  throw new Error(
    'Set ICEBERG_REST_URI and ICEBERG_REST_TOKEN, then pass a SQL query',
  );
}

const catalog = await RestCatalog.connect(endpoint, {
  token,
  ...(warehouse && { warehouse }),
});
try {
  const session = new SqlSession().attachCatalog(
    'lake',
    icebergRestCatalog(catalog),
    ['analytics'],
  );
  const result = await session.query(query, {
    signal: AbortSignal.timeout(30_000),
  });
  console.log(stringifyIcebergJson({
    columns: result.columns.map(({ name, type }) => ({ name, type })),
    rows: result.rows,
  }));
} finally {
  await catalog.flushMetrics();
}
```

Run a quoted query against `analytics`:

```sh
node sql-rest.mjs \
  "SELECT event_id, region FROM lake.analytics.events " \
  "WHERE region = 'eu' ORDER BY event_id LIMIT 100"
```

This example calls `query()` and returns named columns with typed rows as JSON.
Use `execute()` for SQL mutations such as `INSERT`, `UPDATE`, `DELETE`, and
`MERGE`. For examples and supported write behavior, see the
[`iceberg-sql` write workflows][iceberg-sql-workflows]. For parameterized SQL,
pass `parameters` to `session.query()`; see the
[`iceberg-sql` API guide][iceberg-sql-api].

[iceberg-sql-api]:
  https://github.com/Lakehouse-Typescript/iceberg-sql/blob/main/docs/api.md
[iceberg-sql-workflows]:
  https://github.com/Lakehouse-Typescript/iceberg-sql/tree/main/docs

For a trusted local catalog whose table locations use the shared filesystem,
add `allowLocalFileIO: true` to the `RestCatalog.connect()` options.

## Run with read access

For REST access, use a token whose catalog policy grants read access to the
required namespaces and tables. For local tables, run the CLI with filesystem
permissions that allow reads from the selected warehouse paths. Keep
`--allow-local-io` for trusted catalogs that share the process's filesystem.

By default, `compact`, `expire-snapshots`, and `clean-orphan-files` preview
their changes. Use `--apply` for a selected maintenance change;
catalog removal commands also require `--yes`. CLI operations use the catalog
and filesystem access available to the process.

## Read and write

Run this in a scratch directory to create an Iceberg v2 table, add a row, and
update it. The CLI uses v2 by default.

```sh
cat > schema.json <<'JSON'
{
  "type": "struct",
  "schema-id": 0,
  "fields": [
    {"id": 1, "name": "id", "type": "long", "required": true},
    {"id": 2, "name": "message", "type": "string", "required": true}
  ]
}
JSON
iceberg create ./events --input schema.json
printf '%s\n' '{"id":42,"message":"starting"}' |
  iceberg append ./events --input=- --input-format ndjson
printf '%s\n' '{"message":"finished"}' > patch.json
iceberg update-where ./events --input patch.json \
  --where '{"op":"eq","column":"id","value":42}'
iceberg scan ./events --columns id,message --limit 20 --output ndjson
```

The final scan prints `{"id":"42","message":"finished"}`.

The `--where` option accepts an Iceberg predicate as JSON. Use single quotes
around the JSON argument in a shell:

```sh
iceberg scan ./events \
  --where '{"op":"eq","column":"id","value":42}'

where='{"op":"and","predicates":[
  {"op":"gte","column":"id","value":40},
  {"op":"not-null","column":"message"}
]}'
iceberg scan ./events --where "$where"
```

Combine comparisons such as `eq`, `gte`, and `starts-with` with `and`, `or`,
and `not`. Use `in` for a list of values and `is-null` or `not-null` for null
checks.

To try [draft v4 column files](feature-status.md#column-files), use a fresh
table directory throughout the example. Add `--format-version 4` to
`create` and `--column-files` to `update-where`.

Install `arrow-typescript` alongside the CLI to export an Arrow IPC stream with
`iceberg arrow ./events > events.arrow`.

Use `--snapshot`, `--ref`, or `--as-of` to select a point in time. For time,
pass milliseconds since the Unix epoch, a UTC date in `YYYY-MM-DD` form, or an
ISO date-time with `Z` or an explicit offset. Use `schema`, `columns`, or
`info` to inspect the selection. Branches show the current table schema. Tags,
snapshot IDs, and timestamps show the schema for the selected snapshot.

Use `appends`, `changes`, or `append-file-plan` with `--from` and `--to` to
select a snapshot range. Decimal values select snapshot IDs; pass a tag name
directly, or prefix it with `tag:` when it contains only digits. The `--from`
snapshot is exclusive and `--to` is inclusive.
For REST tables that use server-side planning, `append-file-plan` uses the
catalog planner automatically. Pass `--planning server` to request server
planning explicitly, or `--planning client` when the table permits client
planning.

Use `--json` to print one JSON document. Use `--output ndjson` to stream
records. Check the exit status before using streamed output. A command may
print some rows before it exits with an error.

The CLI prints 64-bit integers as decimal strings. It uses tagged objects for
binary values, maps, and non-finite numbers. Supply a long row value as an
integer literal or as `{"$long":"9007199254740993"}`. Use
`{"$binary":"AQI="}` for bytes and `{"$map":[["key",1]]}` for a map.

Use `--lossless` with JSON or NDJSON to emit 64-bit integers as `$long` tags
when piping rows to a table with a compatible schema.

```sh
iceberg scan ./events --output ndjson --lossless \
  | iceberg append ./events-copy --input=- --input-format ndjson
```

Publish Puffin statistics with `table-stats-write TABLE --input BLOBS`, passing
a JSON array of blobs. Encode each blob's `data` as `{"$binary":"AQI="}`.
Use `--snapshot`, `--ref`, or `--as-of` to select its snapshot. Remove a
registered table or partition statistics entry with
`table-stats-remove TABLE SNAPSHOT` or
`partition-stats-remove TABLE SNAPSHOT`.

Pass `--options FILE` for library options such as file sizes, retry counts,
and merge keys. Commands that accept options can also use
`--options-module` with a default options export for KMS clients, custom
transforms, and other runtime callbacks.

Use `transaction TABLE --input steps.json` to publish ordered operations in
one commit. Each step names a transaction method. Its `args` array holds the
method's positional arguments. Available methods:
`append`, `appendFiles`, `appendManifests`, `replacePartitions`, `deleteWhere`,
`deletePositions`, `deleteEqual`, `updateWhere`, `mergeInto`, `overwriteFiles`,
`rowDelta`, `rewriteFiles`, `removeFiles`, `removeDanglingDeletes`,
`updateSchema`, `updateProperties`, `updatePartitionSpec`, `updateSortOrder`,
`upgrade`, `compact`, `rewritePositionDeleteFiles`, `rewriteManifests`, and
`convertEqualityDeletes`.

```json
[
  {"operation":"append","args":[[{"id":42,"message":"starting"}]]},
  {"operation":"updateProperties","args":[{"write.format.default":"parquet"}]}
]
```

To publish changes to several catalog tables atomically, pass
`transaction --input participants.json` with an array of
`{"table":"db.events","steps":[...]}` objects. The catalog must support
multi-table transactions.

## Inspect and maintain

- **Table metadata.** Use `info`, `schema`, `columns`, `metadata`, `snapshots`,
  `history`, `refs`, and `metadata-log-entries`. Read metadata rows with
  `inspect TABLE METADATA_TABLE`. Valid Iceberg names include `snapshots`,
  `history`, `refs`, `metadata_log_entries`, `files`, `data_files`,
  `delete_files`, `entries`, `manifests`, `all_manifests`, `all_files`,
  `all_data_files`, `all_delete_files`, `all_entries`, `partitions`, and
  `position_deletes`. Direct scan shortcuts are `snapshots`, `history`, `refs`,
  `manifests`, `entries`, `partitions`, `delete-files`, `position-deletes`,
  and `metadata-log-entries` are shortcuts. `files TABLE` plans live scan
  tasks; use `inspect TABLE files` to read the `files` metadata table.
- **Rows and plans.** Use `scan`, `count`, `aggregate`, `arrow`, `appends`,
  `changes`, `append-file-plan`, `diff`, `describe-file`, and `validate`.
- **Write rows and files.** Use `create`, `append`, `append-files`,
  `append-manifests`, `replace-partitions`, `delete-equal`, `delete-positions`,
  `delete-where`, `update-where`, `merge`, `overwrite-files`, `row-delta`,
  `rewrite-files`, `remove-files`, and `remove-dangling-deletes`.
- **Evolve tables.** Use `update-schema`, `update-partition-spec`,
  `update-sort-order`, `update-location`, `set-properties`,
  `remove-properties`, `upgrade`, and `add-stats-fields`.
- **Manage snapshots.** Use `set-ref`, `remove-ref`, `rename-branch`,
  `fast-forward`, `rollback`, `rollback-to-time`, `set-current-snapshot`, and
  `cherry-pick`.
- **Maintain tables and files.** Use `compact`, `plan-expiration`,
  `expire-snapshots`, `clean-orphan-files`, `rewrite-manifests`,
  `rewrite-position-deletes`, `convert-equality-deletes`, and
  `repair-file-metrics`.
- **Manage statistics.** Use `partition-stats`, `partition-stats-write`,
  `partition-stats-remove`, `ndv-stats-write`, `table-stats`,
  `table-stats-write`, and `table-stats-remove`.
- **Manage catalog objects.** Use `list-namespaces`, `create-namespace`,
  `namespace-info`, `update-namespace`, `drop-namespace`, `list-tables`,
  `table-exists`, `register-table`, `rename-table`, `drop-table`,
  `unregister-table`, `list-views`, `create-view`, `view-info`, `replace-view`,
  `register-view`, `rename-view`, `rollback-view`, `drop-view`,
  `list-functions`, `function-info`, `create-function`, `replace-function`,
  `rollback-function`, and `run-metadata-cleanup`.
- **Use transactions and constraints.** Use `transaction`, `update-constraints`,
  and `validate-constraints`.

Run `iceberg --help` for the complete command list and
`iceberg COMMAND --help` for each command's arguments and options.

Use `rewrite-manifests TABLE --skip-if-optimal` to keep clean manifests when
combining them would exceed the target size. Pass `--options FILE` to set
`targetSizeBytes` or `content`. The `--refresh-statistics` flag still refreshes
v4 statistics.

Use `create-function FUNCTION --input DEFINITIONS` with a JSON array of
overloads in SQLite or PostgreSQL. Each overload has `parameters`,
`returnType`, and SQL `representations`.

Use `replace-function FUNCTION SIGNATURE --input IMPLEMENTATION` to publish
new representations for one overload. Use `rollback-function FUNCTION
SIGNATURE VERSION` to select an earlier version. Pass the overload's
`definition-id` from `function-info` as the signature.

Set snapshot reference retention when creating or updating a ref with
`set-ref`. Use `--max-ref-age-ms` for tags and named branches. Branches also
support `--min-snapshots-to-keep` and `--max-snapshot-age-ms`.

### Preview maintenance changes

Compaction, snapshot expiration, and orphan cleanup default to preview
mode. Add `--apply` to make the changes, and `--yes` when dropping a
catalog object. Snapshot expiration preserves files by default for local, SQL,
and REST catalogs. Use `--options` to set `cleanupLevel` to `metadata-only`
or `all` to reclaim eligible files with writable storage access and garbage
collection enabled. The expiration preview reports `cleanupLevel` and
`cleanExpiredMetadata`. Use
`--clean-expired-metadata` to prune unused schema and partition spec
definitions from table metadata. REST expiration commits these removals with
the retained snapshot changes and replans them after commit conflicts.

| Operation | Local | SQL catalog | REST catalog |
| --- | --- | --- | --- |
| Create, scan, and write rows | Yes | Yes | With storage access |
| SQL views | Use a catalog | Yes | By endpoint |
| Multi-table transactions | Use a catalog | Yes | By endpoint |
| Apply snapshot expiration | Yes | Yes | With atomic metadata commits |
| Apply orphan cleanup | Node.js and Bun | With file I/O | With file I/O |

Deno supports orphan cleanup previews on local storage and can apply cleanup
with a storage adapter that supports conditional deletion.

SQL catalog here includes SQLite and PostgreSQL. For orphan deletion with
catalog-managed storage, use file I/O that supports conditional deletion and
pass `--trusted-location` for the authorized directory. If a REST mutation
reports an unknown outcome, inspect the catalog state before retrying.

Use `validate` to check scan planning and `validate --verify-rows` to read
the full selected snapshot. Results report `validation` as `planning` or
`rows`.
For native v4, this checks leaf counts against the root manifest, including
leaves that scan planning would skip. Native v4 REST verification uses
client-side planning.
Choose a snapshot with `--snapshot` when validating historical data.

For draft v4 REST server planning, use a catalog that returns a
`column-files` list with each data file. REST constraint mutations use the
catalog's constraint actions and atomic metadata location guard. Configure
these through a catalog module when the server provides them.
