# Iceberg TypeScript — Read and write Apache Iceberg tables

Create Apache Iceberg tables, append rows and scan selected columns from
TypeScript or JavaScript. Run in Node.js, Bun, Deno, browsers or Cloudflare
Workers. The [format guide](docs/feature-status.md) covers v1–v3 and opt-in
support for the pinned v4 draft.

Node.js 22.15+ · [`iceberg-typescript` on npm][npm-package] ·
[Quick start](#quickstart) · [Features][features] · [Guide][guide] ·
[Ecosystem][ecosystem] · [Apache 2.0](LICENSE) ·
[Third-party notices](THIRD_PARTY_NOTICES)

## Quickstart

```sh
npm install iceberg-typescript
```

Save this as `example.mjs`. It writes two events to a temporary table, reads the
new snapshot and removes the directory when the scan finishes.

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

Run `node example.mjs` to see both events.

```text
purchase via web
page_view via mobile
```

Use the table returned by `append` to read the updated snapshot. In TypeScript,
`bindTable` uses the schema to type the rows returned by `scan`.

## Connect a catalog

[Connect a REST catalog](docs/rest-catalogs.md) or
[choose a cloud catalog](docs/cloud-catalogs.md). For a self-hosted server,
start [Iceberg Catalog][catalog-start]. For embedded queries, use
[Iceberg SQL][sql-start].

## Browser quickstart

[Read event IDs over HTTPS](GUIDE.md#browser-quickstart) with a short-lived,
read-only token from your backend.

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
