# Iceberg TypeScript - Read, write and manage Apache Iceberg tables

Define a schema, append rows and scan just the columns you need from
TypeScript or JavaScript. The library runs in Node.js, Bun, Deno, browsers
and Cloudflare Workers. The [format guide](docs/feature-status.md) covers
v1–v3 and opt-in support for the pinned v4 draft.

Node.js 22.15+ · [`iceberg-typescript` on npm][npm-package] ·
[Quick start](#quickstart) · [Install from source](#install-from-source) ·
[CLI](#command-line) ·
[Features][features] · [Guide][guide] ·
[Ecosystem][ecosystem] · [Apache 2.0](LICENSE) ·
[Third-party notices](THIRD_PARTY_NOTICES)

## Quickstart

```sh
npm install iceberg-typescript
```

Save this as `example.mjs`. It writes a purchase and a page view to a
temporary table, then reads the `event` and `channel` columns.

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

Run `node example.mjs` to print both events. The script removes the temporary
directory after the scan.

```text
purchase via web
page_view via mobile
```

Keep the table returned by `append`. It points to the new snapshot, so the
scan sees both events. In TypeScript, `bindTable` infers the row types from
your schema.

## Connect a catalog

[Connect a REST catalog](docs/rest-catalogs.md) or
[choose a cloud catalog](docs/cloud-catalogs.md). For a self-hosted server,
start [Iceberg Catalog][catalog-start]. For embedded queries, use
[Iceberg SQL][sql-start].

## Browser quickstart

[Read event IDs over HTTPS](GUIDE.md#browser-quickstart) with a short-lived,
read-only token from your backend.

## Command line

Use `npx iceberg --help` for the command list and `npx iceberg --version` for
the installed version.

Run `npx iceberg scan --help` to see column, filter and limit options. For a
table you keep on disk, `npx iceberg snapshots ./warehouse/events` lists its
snapshots. The quick start removes its temporary table after the scan.

## Run the example locally

From the repository root, run `npm run demo` after installing dependencies to try the [local example](examples/quickstart.mjs). The scan prints `purchase via web` and `page_view via mobile`.

## Install from source

### Run the local CLI

After `npm install` and `npm run build` in the repository root, use these commands to see the options and version for `iceberg`.

```sh
npm run --silent cli -- --help
npm run --silent cli -- --version
```

### Test the npm archive

From the repository root, build the package and try it in a temporary project.

```sh
npm install
app=$(mktemp -d)
npm pack --silent --pack-destination "$app"
npm --prefix "$app" install "$app"/*.tgz
(cd "$app" && node --input-type=module -e "import { defineSchema, required } from 'iceberg-typescript'; console.log(defineSchema([required('id', 'long')]).fields[0].name)")
```

The schema has one column named `id`. With this build, you can also use
`const table = await LocalTable.createBound(directory, schema)` to create
a local table and bind its row type in one step. See the [scan
examples](docs/api.md) for projections and read limits.

## Guides

[Table API](docs/api.md) · [CLI](docs/cli.md) ·
[Storage setup](docs/configuration.md) · [API reference][api-reference] ·
[Development](docs/development.md)

[api-reference]: https://lakehouse-typescript.github.io/iceberg-typescript/

[sql-start]: https://github.com/Lakehouse-Typescript/iceberg-sql#quickstart

[catalog-start]:
https://github.com/Lakehouse-Typescript/iceberg-catalog#quick-start

[npm-package]: https://www.npmjs.com/package/iceberg-typescript

[features]:
https://github.com/Lakehouse-Typescript/iceberg-typescript/blob/main/FEATURES.md

[guide]:
https://github.com/Lakehouse-Typescript/iceberg-typescript/blob/main/GUIDE.md

[ecosystem]: https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs
