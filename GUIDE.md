# Iceberg table scans and catalog connections

[Project overview](README.md) · [Quick start](README.md#quickstart) · [CLI](README.md#command-line) · [Features](FEATURES.md)

- [Typed tables and snapshots](#typed-tables-and-snapshots)
- [Browser quickstart](#browser-quickstart)
- [Connect a catalog](#connect-a-catalog)
- [Guides](#guides)
- [Narrow caught errors](#narrow-caught-errors)
- [Development](#development)

## Typed tables and snapshots

Start with the [local table example](README.md#quickstart).

The [command line](docs/cli.md) uses `iceberg`. Its aliases are `iceberg-ts`
and `iceberg-typescript`.

This example needs Node.js 22.15 or later. Bun 1.4.5 and Deno 2.9.6 are also
supported. See [configuration](docs/configuration.md) for browser and Worker
setup.

In TypeScript, `LocalTable.create`
infers append rows from `defineSchema` and preserves them across appends.
Use `bindTable` for typed scans and schema checks at publication. An explicit
`SchemaInput` or a reopened table supports dynamic rows. Bind again after a
schema change to select the new row type.

For a single example row, put `break` after `console.log` inside the
`for await` loop. The iterator closes on exit and the `finally` block
still removes the temporary table.

To query the same files from two engines, choose **Read Delta rows with
Spark and Iceberg** in the [ecosystem examples][ecosystem-examples].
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
narrows `error.icebergCode` to `'COMMIT_CONFLICT'`. Pass `error` alone to match the class. Pass several values to match any one of them.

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

[Polaris]: docs/rest-catalogs.md#polaris

[Nessie]: docs/rest-catalogs.md#project-nessie

[Gravitino]: docs/rest-catalogs.md#gravitino

[Lakekeeper]: docs/rest-catalogs.md#lakekeeper

[AWS Glue]: docs/cloud-catalogs.md#aws-glue

[Google BigLake]: docs/cloud-catalogs.md#google-biglake

[Fabric OneLake]: docs/cloud-catalogs.md#microsoft-fabric-onelake

[api-reference]: https://lakehouse-typescript.github.io/iceberg-typescript/

[ecosystem-examples]:
https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs#quick-start
