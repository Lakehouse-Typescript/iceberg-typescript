# Iceberg TypeScript — Read and write Apache Iceberg tables

`iceberg-typescript` is an open-source TypeScript library for reading and
writing Apache Iceberg tables in Node.js, Bun, Deno, browsers, and Cloudflare
Workers. Define a schema, append rows, and scan selected columns. The [feature
guide](docs/feature-status.md) covers Iceberg v1–v3 and opt-in support for the
pinned v4 draft.

[![npm version][badge-version]][npm-package]
[![weekly downloads][badge-downloads]][npm-package]
[![license][badge-license]][npm-package]
[![TypeScript types][badge-types]][npm-package]

Node.js 22.15+ · [`iceberg-typescript` on npm][lh-pkg] · [Ecosystem][lh-hub]

[Quick start](#quickstart) · [Browser](#browser-quickstart) ·
[Catalogs](#connect-a-catalog) · [Features][features] · [Guides](#guides) ·
[Development](#development) · [License](#license)

For embedded SQL, use [`iceberg-sql`][sql-start]. To host a REST catalog,
use [`iceberg-catalog`][catalog-start].

## Quickstart

The [command line](docs/cli.md) uses `iceberg`. Its aliases are `iceberg-ts`
and `iceberg-typescript`.

This example needs Node.js 22.15 or later. Bun 1.4.5 and Deno 2.9.6 are also
supported. See [configuration](docs/configuration.md) for browser and Worker
setup.

Install the package:

```sh
npm install iceberg-typescript
```

Save this as `example.mjs`. It writes two events to a temporary table and
removes the directory after the scan. Each run starts with a fresh table.

In TypeScript, `LocalTable.create`
infers append rows from `defineSchema` and preserves them across appends.
Use `bindTable` for typed scans and schema checks at publication. An explicit
`SchemaInput` or a reopened table supports dynamic rows. Bind again after a
schema change to select the new row type.

```js
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { defineSchema, required } from 'iceberg-typescript';
import { bindTable, LocalTable } from 'iceberg-typescript/table';

const directory = await mkdtemp(join(tmpdir(), 'iceberg-'));

try {
  const schema = defineSchema([
    required('event', 'string'),
    required('channel', 'string'),
  ]);
  const local = await LocalTable.create(directory, schema);
  let table = bindTable(local, schema);
  table = await table.append([
    { event: 'purchase', channel: 'web' },
    { event: 'page_view', channel: 'mobile' },
  ]);

  for await (const row of table.scan({ columns: ['event', 'channel'] })) {
    console.log(row.event + ' via ' + row.channel);
  }
} finally {
  await rm(directory, { recursive: true, force: true });
}
```

Run it with `node example.mjs`. It prints:

```text
purchase via web
page_view via mobile
```

Use the handle returned by `append` to read the new snapshot. For a wider
table, list just the columns you need in `scan` and process rows as they
arrive. See the [API guide](docs/api.md) for more examples.

For a single example row, put `break` after `console.log` inside the
`for await` loop. The iterator closes on exit and the `finally` block
still removes the temporary table.

To query the same files from two engines, follow [Read Delta rows with Spark
and Iceberg](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs/blob/main/docs/guides/delta-spark-iceberg.md).
The example builds Iceberg metadata for an existing Delta table, then scans
the same Parquet files with `LocalTable`.

## Browser quickstart

Read an existing table from a browser through a REST catalog. The table must
have a `long` column named `event_id`, and its files must be available over
HTTPS. Replace the URL, token, and warehouse with your values.

```js
import { createHttpFileIO, RestCatalog } from 'iceberg-typescript';

async function readEventIds({ catalogUrl, token, warehouse }) {
  const fileIO = createHttpFileIO();
  const catalog = await RestCatalog.connect(catalogUrl, {
    token,
    warehouse,
    fileIO: () => fileIO,
  });

  const table = { namespace: ['analytics'], name: 'events' };
  for await (const row of catalog.scan(table, { columns: ['event_id'] })) {
    console.log(String(row.event_id));
  }
}

await readEventIds({
  catalogUrl: 'https://catalog.example.com',
  token: '<short-lived token from your backend>',
  warehouse: 'analytics',
});
```

Iceberg `long` IDs can exceed the exact integer range of a JavaScript
`number`. Converting directly to a string keeps every digit for display
and for JSON payloads.

Pass a short-lived, read-only token from your backend. Configure the catalog
and file host to allow your app's origin. For signed URLs and browser writes,
see the [browser setup guide](docs/configuration.md).

## Connect a catalog

- **REST catalogs:** [Polaris], [Nessie], [Gravitino], and [Lakekeeper].
- **Cloud catalogs:** [AWS Glue], [Google BigLake], and [Fabric OneLake].
- **SQL:** Use [`iceberg-sql`](docs/cli.md#query-with-sql), or connect
  [ClickHouse or DuckDB](docs/sql-engines.md).
- **Browsers and Workers:** Follow the
  [web setup](docs/configuration.md#browsers-and-cloudflare-workers).

## Guides

- [API guide](docs/api.md) and [command line guide](docs/cli.md)
- [Distributed REST scans](docs/api.md#distributed-rest-scans),
  [distributed compaction](docs/api.md#distributed-compaction), and
  [REST table lifecycle](docs/api.md#manage-rest-table-lifecycle)
- Browse the [hosted API reference][api-reference], or generate it locally
  with `npm run docs:api`.
- [Catalog and storage setup](docs/configuration.md)
- [REST catalog server](docs/rest-server.md) and
  [projects and warehouses](docs/warehouse-catalogs.md)
- [Supported features](docs/feature-status.md) and
  [platform scenarios](docs/platform-scenarios.md)
- [Read and validate metadata](docs/metadata-package.md)
- [Troubleshooting](docs/api.md#troubleshoot-common-failures)
- [Share a table between Bun and Node.js](docs/bun.md)

## Narrow caught errors

Import `isIcebergError` from `iceberg-typescript` or
`iceberg-typescript/errors`. `isIcebergError(error, 'COMMIT_CONFLICT')`
narrows `error.icebergCode` to `'COMMIT_CONFLICT'`. Pass several values to
match any of them, or just `error` to match the class.

## Development

Published Node.js modules retain readable line breaks and include linked source
maps. Run Node with `--enable-source-maps` to see TypeScript locations in
stack traces.

From a local copy of the repository, run `npm ci` to install dependencies
and `npm test` to run the checks. See the
[development guide](docs/development.md) for builds and interoperability.
See [benchmark instructions](benchmarks/README.md) to compare engines.

### Check how much a limited scan reads

Compare the visible rows with the manifests and data files opened by the
scan. The fixtures cover row, column and Arrow results across table versions
1 through 3.

```sh
npm run build
node --test test/scans/scan-limit.test.mjs
```

## Lakehouse TypeScript ecosystem

Open-source data infrastructure libraries for TypeScript and JavaScript.

- [iceberg-typescript][npm-package] — Apache Iceberg tables.
- [delta-typescript][npm-delta] — Delta Lake tables.
- [iceberg-sql][npm-sql] — Embedded SQL.
- [iceberg-catalog][npm-catalog] — REST catalog and SQL server.
- [parquet-typescript][npm-parquet] — Parquet files.
- [avro-type][npm-avro] — Avro files and serialization.

## License

[Apache License 2.0](LICENSE) · [Third-party notices](THIRD_PARTY_NOTICES)

[Polaris]: docs/rest-catalogs.md#polaris
[Nessie]: docs/rest-catalogs.md#project-nessie
[Gravitino]: docs/rest-catalogs.md#gravitino
[Lakekeeper]: docs/rest-catalogs.md#lakekeeper
[AWS Glue]: docs/cloud-catalogs.md#aws-glue
[Google BigLake]: docs/cloud-catalogs.md#google-biglake
[Fabric OneLake]: docs/cloud-catalogs.md#microsoft-fabric-onelake

[badge-version]: https://img.shields.io/npm/v/iceberg-typescript
[badge-downloads]: https://img.shields.io/npm/dw/iceberg-typescript
[badge-license]: https://img.shields.io/npm/l/iceberg-typescript
[badge-types]: https://img.shields.io/npm/types/iceberg-typescript
[features]:
https://github.com/Lakehouse-Typescript/iceberg-typescript/blob/main/FEATURES.md
[api-reference]: https://lakehouse-typescript.github.io/iceberg-typescript/
[npm-package]: https://www.npmjs.com/package/iceberg-typescript
[npm-delta]: https://www.npmjs.com/package/delta-typescript
[sql-start]:
  https://github.com/Lakehouse-Typescript/iceberg-sql#quickstart
[catalog-start]:
  https://github.com/Lakehouse-Typescript/iceberg-catalog#quick-start
[npm-sql]: https://www.npmjs.com/package/iceberg-sql
[npm-catalog]: https://www.npmjs.com/package/iceberg-catalog
[npm-parquet]: https://www.npmjs.com/package/parquet-typescript
[npm-avro]: https://www.npmjs.com/package/avro-type

[lh-pkg]: https://www.npmjs.com/package/iceberg-typescript
[lh-hub]: https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs
