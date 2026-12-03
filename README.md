# iceberg-typescript

Apache Iceberg is a format for storing large datasets as tables. This package
lets JavaScript and TypeScript apps read and write those tables. It supports
Iceberg v1, v2, and v3, plus the current v4 draft when you opt in.
Run it in Node.js, Bun, Deno, a browser, or a Cloudflare Worker. See the
[feature guide](docs/feature-status.md) for details.

## Quickstart

This example needs Node.js 22.15 or later. Bun 1.4.5 and Deno 2.9.6 are also
supported. See [configuration](docs/configuration.md) for browser and Worker
setup.

Install the package:

```sh
npm install iceberg-typescript
```

Save this as `example.mjs`. It creates a temporary table, writes one row, and
prints `finished`.

```js
import { mkdtemp, rm } from 'node:fs/promises';
import { join } from 'node:path';
import { defineSchema, required } from 'iceberg-typescript';
import { LocalTable } from 'iceberg-typescript/table';

const directory = await mkdtemp(join(import.meta.dirname, 'iceberg-'));
try {
  const schema = defineSchema([required('message', 'string')]);
  let table = await LocalTable.create(directory, schema);
  table = await table.append([{ message: 'finished' }]);

  for await (const row of table.scan({ columns: ['message'] })) {
    console.log(row.message);
  }
} finally {
  await rm(directory, { recursive: true, force: true });
}
```

Run it with `node example.mjs`. See the [API guide](docs/api.md) for more
examples.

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
    console.log(row.event_id);
  }
}

await readEventIds({
  catalogUrl: 'https://catalog.example.com',
  token: '<short-lived token from your backend>',
  warehouse: 'analytics',
});
```

Pass a short-lived, read-only token from your backend. Configure the catalog
and file host to allow your app's origin. For signed file URLs, browser writes,
and a complete setup, see [browser and Worker setup](docs/configuration.md#browsers-and-cloudflare-workers).

## Connect a catalog

- **REST catalogs:** [Polaris], [Nessie], [Gravitino], and [Lakekeeper].
- **Cloud catalogs:** [AWS Glue], [Google BigLake], and [Fabric OneLake].
- **SQL:** Use [`iceberg-sql`](docs/cli.md#query-with-sql), or connect
  [ClickHouse or DuckDB](docs/sql-engines.md).
- **Browsers and Workers:** Follow the
  [web setup](docs/configuration.md#browsers-and-cloudflare-workers).

## Guides

- [API guide](docs/api.md) and [command line guide](docs/cli.md)
- [Catalog and storage setup](docs/configuration.md)
- [REST catalog server](docs/rest-server.md) and
  [projects and warehouses](docs/warehouse-catalogs.md)
- [Supported features](docs/feature-status.md) and
  [platform scenarios](docs/platform-scenarios.md)
- [Read and validate metadata](docs/metadata-package.md)
- [Troubleshooting](docs/api.md#troubleshoot-common-failures)
- [Share a table between Bun and Node.js](docs/bun.md)

## Development

From a local copy of the repository, run `npm ci` to install dependencies
and `npm test` to run the checks. See the
[development guide](docs/development.md) for builds and interoperability.
See [benchmark instructions](benchmarks/README.md) to compare engines.

## License

[Apache License 2.0](LICENSE) · [Third-party notices](THIRD_PARTY_NOTICES)

[Polaris]: docs/rest-catalogs.md#polaris
[Nessie]: docs/rest-catalogs.md#project-nessie
[Gravitino]: docs/rest-catalogs.md#gravitino
[Lakekeeper]: docs/rest-catalogs.md#lakekeeper
[AWS Glue]: docs/cloud-catalogs.md#aws-glue
[Google BigLake]: docs/cloud-catalogs.md#google-biglake
[Fabric OneLake]: docs/cloud-catalogs.md#microsoft-fabric-onelake
