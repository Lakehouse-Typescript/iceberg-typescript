# iceberg-typescript

Apache Iceberg tracks which data files belong to each table and its history.
This package supports v1–v3 tables, with opt-in support for the pinned v4 draft.
`iceberg-typescript` lets you read and write Iceberg tables from TypeScript and
JavaScript.

See the [feature guide](docs/feature-status.md) to check which features are
covered.

- **Node.js, Bun, and Deno.** Open a table from a local folder, or use a
  catalog to find tables in REST, SQLite, or PostgreSQL.
- **Browsers and Cloudflare Workers.** Use the same package to connect to a
  table on a remote service.

## Quickstart

Choose a runtime. The versions below are the oldest versions this package
supports.

- Node.js 22.15
- Bun 1.4.5
- Deno 2.9.6

Install [iceberg-typescript from npm][npm].

```sh
npm install iceberg-typescript
```

Save the code below as `example.mjs`. It creates a temporary table, adds two
rows, then reads the message in the row with ID 2.

```js
import { mkdtemp, rm } from 'node:fs/promises';
import { join } from 'node:path';
import { defineSchema, required } from 'iceberg-typescript';
import { LocalTable } from 'iceberg-typescript/table';

const schema = defineSchema([
  required('id', 'long'),
  required('message', 'string'),
]);

const directory = await mkdtemp(join(import.meta.dirname, 'iceberg-example-'));
try {
  const emptyTable = await LocalTable.create(directory, schema);
  const table = await emptyTable.append([
    { id: 1n, message: 'started' },
    { id: 2n, message: 'finished' },
  ]);

  for await (const row of table.scan({
    columns: ['message'],
    where: { op: 'gte', column: 'id', value: 2n },
  })) {
    console.log(row.message);
  }
} finally {
  await rm(directory, { recursive: true, force: true });
}
```

Run the example from the folder that contains `example.mjs`. It prints
`finished`. When the script ends, it deletes the temporary table folder.

- Node.js with `node example.mjs`
- Bun with `bun example.mjs`
- Deno with the following filesystem permissions

  ```sh
  deno run --no-lock --node-modules-dir=manual \
    --allow-read="$PWD" --allow-write="$PWD" example.mjs
  ```

`append()` returns the updated table. Use it to read the new rows. This
example deletes its temporary folder when it ends. To keep the table, save it
to a permanent folder and remove the cleanup code. Later, open it with
`LocalTable.open(directory)`.

## Connect an Iceberg catalog

A catalog stores table names and helps apps find their data. Choose a REST
catalog below for a Node.js example. Each guide shows the URL, sign-in steps,
and storage settings.

[Polaris] · [Nessie] · [Gravitino] · [Lakekeeper]

For a cloud catalog, choose [AWS Glue], [Google BigLake], or
[Fabric OneLake].

To run SQL in your app, use `iceberg-sql` with a SQLite or PostgreSQL catalog,
or register an open table with `icebergSource(table)`. See the
[catalog SQL example](docs/cli.md#query-with-sql). To use another SQL engine,
see the [ClickHouse] or [DuckDB] guide.

To query a REST catalog from a browser, follow the
[browser SQL guide](docs/configuration.md#query-a-browser-table-with-sql).

Follow the [web quickstarts][Web setup] to write from Cloudflare Workers or
read tables in a browser.

## Documentation

- Learn how to open, read, write, and update tables. See the [API guide],
  [API reference], and [CLI guide](docs/cli.md).
- Connect to a catalog or choose storage. See [Configuration] and [Web setup].
- Run a catalog service. See the [REST server guide](docs/rest-server.md) and
  [Projects and warehouses](docs/warehouse-catalogs.md).
- Find help for scan and write errors in [Troubleshooting].
- Share a local SQLite catalog between Bun and Node.js with the [Bun
  quickstart].
- Check supported Iceberg versions and catalog features in [Feature status]
  and the [v4 draft guide][Opt-in draft v4].
- See which local, cloud, and test setups are covered in
  [Platform scenarios](docs/platform-scenarios.md).
- [Read and check table metadata][Metadata guide].

## Development

From a local copy of the repository, run `npm ci` to install dependencies
and `npm test` to run the tests. The [development guide](docs/development.md)
shows how to find code, build a release, and check that Java can read the same
tables.

For benchmarks against Iceberg Go, Iceberg Rust, and other Parquet readers,
see `benchmarks/README.md` in your local copy of the repository.

## License

[Apache License 2.0](LICENSE) · [Third-party notices](THIRD_PARTY_NOTICES)

[API guide]: docs/api.md
[API reference]: docs/development.md#api-reference
[Configuration]: docs/configuration.md
[Troubleshooting]: docs/api.md#troubleshoot-common-failures
[Polaris]: docs/rest-catalogs.md#polaris
[Nessie]: docs/rest-catalogs.md#project-nessie
[Gravitino]: docs/rest-catalogs.md#gravitino
[Lakekeeper]: docs/rest-catalogs.md#lakekeeper
[AWS Glue]: docs/cloud-catalogs.md#aws-glue
[Google BigLake]: docs/cloud-catalogs.md#google-biglake
[Fabric OneLake]: docs/cloud-catalogs.md#microsoft-fabric-onelake
[ClickHouse]: docs/sql-engines.md#clickhouse
[DuckDB]: docs/sql-engines.md#duckdb
[Bun quickstart]: docs/bun.md
[Web setup]: docs/configuration.md#browsers-and-cloudflare-workers
[Feature status]: docs/feature-status.md
[Opt-in draft v4]: docs/feature-status.md#draft-v4
[Metadata guide]: docs/metadata-package.md
[npm]: https://www.npmjs.com/package/iceberg-typescript
