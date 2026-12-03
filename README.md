# iceberg-typescript

Read and write Apache Iceberg tables with JavaScript or TypeScript.
This package supports v1–v3 tables. Opt in to use the pinned v4 draft.
Use it in Node.js, Bun, Deno, browsers, and Cloudflare Workers. See the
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
