# Share an Iceberg table between Bun and Node.js

[Project overview](../README.md) · [Quick start](../README.md#quickstart) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

Use Bun and Node.js to read and write the same Iceberg table through SQLite.
You'll need Bun 1.4.5 or later and Node.js 24. Keep the SQLite database and
the warehouse directory on your machine. The warehouse holds the Iceberg
table files.

## Install the package

Install the npm package in your app directory with Bun.

```sh
bun add iceberg-typescript
```

## Save the script

Save this as `sqlite-roundtrip.mts`. Bun runs the TypeScript file directly.
The script closes the catalog before each process exits.

```ts
import { mkdir } from 'node:fs/promises';
import { join, resolve } from 'node:path';
import type { Schema } from 'iceberg-typescript/metadata';
import { SQLiteCatalog } from 'iceberg-typescript/catalog-sql';

const [command, directory, value] = process.argv.slice(2);
if (
  !directory ||
  (command !== 'seed' && command !== 'append' && command !== 'scan')
) {
  throw new Error(
    'Usage: sqlite-roundtrip.mts seed|append|scan DIRECTORY [ID]',
  );
}

const root = resolve(directory);
await mkdir(root, { recursive: true });
const catalog = await SQLiteCatalog.open(join(root, 'catalog.db'), {
  warehouse: join(root, 'warehouse'),
  name: 'iceberg',
});
const id = { namespace: ['analytics'], name: 'events' };
try {
  if (command === 'seed') {
    const schema: Schema = {
      type: 'struct',
      'schema-id': 0,
      fields: [{ id: 1, name: 'id', type: 'long', required: true }],
    };
    await catalog.createNamespace(id.namespace);
    const table = await catalog.createTable(id, schema, { formatVersion: 3 });
    await table.append([{ id: 9_007_199_254_740_993n }], { format: 'parquet' });
  } else if (command === 'append') {
    if (value === undefined || !/^-?\d+$/.test(value)) {
      throw new Error('Pass an Iceberg long as a decimal integer');
    }
    const table = await catalog.loadTable(id);
    await table.append([{ id: BigInt(value) }], { format: 'avro' });
  }

  const table = await catalog.loadTable(id);
  const ids: bigint[] = [];
  for await (const row of table.scan({ columns: ['id'] })) {
    if (typeof row.id !== 'bigint') {
      throw new TypeError('Expected an Iceberg long');
    }
    ids.push(row.id);
  }
  ids.sort((a, b) => a < b ? -1 : Number(a > b));
  console.log(JSON.stringify(ids.map(String)));
} finally {
  catalog.close();
}
```

## Run the example

Choose a new directory and run the commands in order.

1. Bun writes a row to a Parquet file.
2. Node.js reads that row and appends a row in an Avro file.
3. Bun opens the catalog again and reads both rows.

The output uses decimal strings to keep the signed 64-bit IDs exact in JSON.

```sh
bun sqlite-roundtrip.mts seed ./iceberg-demo
node sqlite-roundtrip.mts scan ./iceberg-demo
# ["9007199254740993"]
node sqlite-roundtrip.mts append ./iceberg-demo -9223372036854775808
bun sqlite-roundtrip.mts scan ./iceberg-demo
# ["-9223372036854775808","9007199254740993"]
```

Keep the same catalog name, database, and warehouse paths when both
runtimes use the table. [SQLite catalog configuration]

[SQLite catalog configuration]: configuration.md#sqlite-and-postgresql-catalogs
