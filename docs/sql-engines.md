# Use Iceberg tables with ClickHouse and DuckDB

[Project overview](../README.md) · [Quick start](../README.md#quickstart) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

Use Node.js to create an Iceberg table. Then query the same table from
ClickHouse or DuckDB. This guide also shows how to write to a local table
from ClickHouse and how to write through a shared REST catalog.

Run `npm install iceberg-typescript` in your app before the Node.js examples.

On this page

- [Create a table from TypeScript](#create-an-iceberg-table-with-typescript)
- [ClickHouse](#clickhouse)
- [DuckDB](#duckdb)
- [Tested workflows](#tested-workflows)

## Create an Iceberg table with TypeScript

Save this as `seed.mjs` and run `node seed.mjs /absolute/path/to/ts-events`.
Choose a new directory. The script prints the committed metadata file for
the DuckDB example. The directory itself is the input for ClickHouse.

```js
import { resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { LocalTable } from 'iceberg-typescript/table';

const directory = resolve(process.argv[2] ?? 'ts-events');
const table = await LocalTable.create(directory, {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'id', type: 'long', required: true },
    { id: 2, name: 'region', type: 'string', required: true },
  ],
}, { formatVersion: 2 });
const { metadataLocation } = await table.append([
  { id: 2n, region: 'us' },
  { id: 9_007_199_254_740_993n, region: 'eu' },
]);
console.log(metadataLocation.startsWith('file:')
  ? fileURLToPath(metadataLocation)
  : metadataLocation);
```

## ClickHouse

Use `clickhouse local --multiquery` to run the SQL on your machine.
Start it from a directory that contains your local Iceberg warehouse.
The examples cast IDs to text. This keeps each 64-bit value exact in JSON and
in clients that represent numbers as doubles.

### Read a TypeScript table in ClickHouse

Replace `<WAREHOUSE_PATH>` with the absolute directory passed to `seed.mjs`.

```sql
SELECT toString(id) AS id, region
FROM icebergLocal('<WAREHOUSE_PATH>')
ORDER BY id;
```

### Write an Iceberg table with ClickHouse

Use a different, new absolute directory. Pass the absolute path to
`IcebergLocal` so the files named in the committed metadata are reachable
from your Node.js process.

```sql
SET allow_insert_into_iceberg = 1;
CREATE TABLE clickhouse_events (id Int64, region String)
ENGINE = IcebergLocal('<WAREHOUSE_PATH>', 'Parquet');
INSERT INTO clickhouse_events VALUES (2, 'us'), (9007199254740993, 'eu');
SELECT toString(id) AS id, region FROM clickhouse_events ORDER BY id;
```

### Read a ClickHouse table from TypeScript

Save this as `read-table.mjs`. Pass the directory ClickHouse wrote to as the
first argument.

```js
import { LocalTable } from 'iceberg-typescript/table';

const table = await LocalTable.open(process.argv[2]);
const rows = await Array.fromAsync(table.scan({ columns: ['id', 'region'] }));
rows.sort((a, b) => a.id < b.id ? -1 : Number(a.id > b.id));
console.log(JSON.stringify(rows.map(({ id, region }) => ({
  id: String(id), region,
}))));
```

### Attach the Lakekeeper warehouse in ClickHouse

Use the same [shared table] as the DuckDB example. Replace the endpoint and
warehouse placeholders. Set `<AUTH_HEADER>` to
`Authorization: Bearer <token>`. Run this in the
same ClickHouse session as the query and append.

```sql
SET allow_database_iceberg = 1;
SET allow_insert_into_iceberg = 1;
CREATE DATABASE lake ENGINE = DataLakeCatalog('<CATALOG_URL>')
SETTINGS
  catalog_type = 'rest',
  warehouse = '<WAREHOUSE>',
  auth_header = '<AUTH_HEADER>',
  vended_credentials = 1;
```

### Read the shared table in ClickHouse

ClickHouse uses the namespace and table together as a quoted identifier.
Replace `analytics` with the namespace used by `shared-table.mjs`.

```sql
SELECT toString(id) AS id FROM lake.`analytics.engine_events` ORDER BY id;
```

### Append from ClickHouse

Run this on the disposable table from the example. If DuckDB has already
added ID `2`, a fresh ClickHouse or TypeScript query will return IDs `2`,
`7`, and `9007199254740993`.

```sql
INSERT INTO lake.`analytics.engine_events` VALUES (7);
```

Before reading this commit in DuckDB, run
`node shared-table.mjs rewrite-manifests`, then start a fresh DuckDB session
and reattach the warehouse. DuckDB requires a `content` header in the v2 manifests
written by ClickHouse 26.9. The TypeScript command adds this header in a
new snapshot and reuses the existing data files.
[Iceberg manifest specification]

## DuckDB

Use the `duckdb` CLI. The `iceberg` extension enables direct table scans and
catalog attachments. The first `INSTALL` downloads the extension.

### Read a TypeScript table in DuckDB

Replace `<METADATA_PATH>` with the full path printed by `seed.mjs`. An
explicit metadata file selects the snapshot committed in that file.

```sql
INSTALL iceberg;
LOAD iceberg;
SELECT CAST(id AS VARCHAR) AS id, region
FROM iceberg_scan('<METADATA_PATH>')
ORDER BY id;
```

### Seed and read a shared Iceberg table from TypeScript

Use a [Lakekeeper warehouse](rest-catalogs.md#lakekeeper) with S3 credential
vending and an existing, disposable namespace such as `analytics`. Set
`ICEBERG_CATALOG_URL`, `ICEBERG_WAREHOUSE`, `ICEBERG_TOKEN`, and optionally
`ICEBERG_NAMESPACE`. For S3-compatible storage, also set
`ICEBERG_S3_ENDPOINT` and `ICEBERG_S3_REGION`.

Install `@aws-sdk/client-s3` for the TypeScript client's S3 access.

Save as `shared-table.mjs` and run `node shared-table.mjs seed` once to create
`engine_events` and write the first row. Run `node shared-table.mjs` after
the SQL engine steps to read the newest snapshot from a fresh connection.

```js
import { defineSchema, required } from 'iceberg-typescript';
import { RestCatalog } from 'iceberg-typescript/rest';

const env = process.env;
const action = process.argv[2];
const catalog = await RestCatalog.connect(env.ICEBERG_CATALOG_URL, {
  warehouse: env.ICEBERG_WAREHOUSE,
  token: env.ICEBERG_TOKEN,
  accessDelegation: 'vended-credentials',
  s3: {
    ...(env.ICEBERG_S3_REGION && { region: env.ICEBERG_S3_REGION }),
    ...(env.ICEBERG_S3_ENDPOINT && {
      endpoint: env.ICEBERG_S3_ENDPOINT,
      pathStyle: true,
    }),
  },
});
const id = {
  namespace: [env.ICEBERG_NAMESPACE ?? 'analytics'],
  name: 'engine_events',
};
if (action === 'seed') {
  const schema = defineSchema([required('id', 'long')]);
  const table = await catalog.createTable(id, schema, {
    formatVersion: 2,
  });
  await table.append([{ id: 9_007_199_254_740_993n }]);
} else if (action === 'rewrite-manifests') {
  await catalog.rewriteManifests(id);
}
const rows = await Array.fromAsync(catalog.scan(id, { columns: ['id'] }));
rows.sort((a, b) => a.id < b.id ? -1 : Number(a.id > b.id));
console.log(JSON.stringify(rows.map(({ id }) => String(id))));
```

### Attach the Lakekeeper warehouse in DuckDB

Replace the warehouse, endpoint, and token placeholders with the values
used by the Node.js script. Run this in the same DuckDB session as the next
two snippets. Use the temporary secret for the current session.

```sql
INSTALL httpfs;
LOAD httpfs;
INSTALL iceberg;
LOAD iceberg;
CREATE SECRET lakekeeper_session (TYPE iceberg, TOKEN '<CATALOG_TOKEN>');
ATTACH '<WAREHOUSE>' AS lake (
  TYPE iceberg, URI '<CATALOG_URL>', SECRET lakekeeper_session
);
```

### Read the shared table in DuckDB

Replace `analytics` with the namespace used by `shared-table.mjs`.

```sql
SELECT CAST(id AS VARCHAR) AS id
FROM lake.analytics.engine_events
ORDER BY id;
```

### Append from DuckDB

Run this on the disposable table from the example. It adds ID `2` to the
shared table. Query it again in DuckDB or run `node shared-table.mjs` in a fresh
process to see the new row.

```sql
INSERT INTO lake.analytics.engine_events VALUES (2);
```

## Tested workflows

The [engine interoperability suite](development.md#sql-engine-interoperability)
runs these examples with ClickHouse 26.9.40.9 and DuckDB 2.0.1. It installs
the npm package before running them. The examples use Iceberg v2.
DuckDB also has a separate direct-read check for v3 Puffin deletion vectors.

[ClickHouse Iceberg documentation] · [DuckDB Iceberg documentation]

[ClickHouse Iceberg documentation]:
  https://clickhouse.com/docs/reference/engines/database-engines/datalake
[DuckDB Iceberg documentation]:
  https://duckdb.org/docs/current/core_extensions/iceberg/overview
[Iceberg manifest specification]: https://iceberg.apache.org/spec/#manifests
[shared table]: #seed-and-read-a-shared-iceberg-table-from-typescript
