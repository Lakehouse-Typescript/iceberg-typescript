# Read and validate Iceberg metadata

[Project overview](../README.md) · [Quick start](../README.md#quickstart) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

Use `iceberg-typescript/metadata` to read and check Iceberg table metadata.
It reads regular JSON files and gzip-compressed JSON files. It uses JavaScript
`bigint` so 64-bit integers keep all their digits. You can use it in Node.js,
Bun, Deno, and modern browsers.

## Install and parse metadata

Install `iceberg-typescript` from npm in your app.

```sh
npm install iceberg-typescript
```

Save this example as `metadata.mjs` and run `node metadata.mjs`. It creates
metadata in memory, serializes it to Iceberg JSON and reads it back. The
file URL identifies the table location. The example leaves the disk untouched.

```js
import {
  createMetadata, defineSchema, parseMetadata, required,
  schemaFor, selectSnapshot, stringifyIcebergJson,
} from 'iceberg-typescript/metadata';

const schema = defineSchema([required('event', 'string')]);
const initial = createMetadata('file:///warehouse/events', schema);
const json = stringifyIcebergJson(initial);
const metadata = parseMetadata(json);

console.log(schemaFor(metadata).fields.map(field => field.name));
console.log(selectSnapshot(metadata)?.['snapshot-id'] ?? 'Empty table');
```

The first line prints `[ 'event' ]`. A new table has its schema before its
first snapshot, so the second line prints `Empty table`.

## Read a metadata file

For an existing table, pass the bytes of a metadata file directly to
`parseMetadata`. Save this as `read.mjs` and run
`node read.mjs /path/to/v1.metadata.json`.

```js
import { readFile } from 'node:fs/promises';
import {
  parseMetadata, schemaFor, selectSnapshot,
} from 'iceberg-typescript/metadata';

const metadata = parseMetadata(await readFile(process.argv[2]));
console.log(schemaFor(metadata).fields);
console.log(selectSnapshot(metadata)?.['snapshot-id'] ?? 'Empty table');
```

Pass `{ strictSchemaVersion: true }` to `parseMetadata` to check schema
features against the table version.

## Use it in a browser

For the browser, use the metadata entry point with a bundler. Use a browser
with Web Crypto, `JSON.rawJSON`, and the `context.source` field in the
`JSON.parse` reviver. This field lets the parser preserve the original text
of large integers.

## Handle validation errors

Use `getIcebergErrorCode(error)` to identify a validation error. Codes include
`INVALID_METADATA` and `UNSUPPORTED_FEATURE`. The parser keeps the original
details, including the message and `SyntaxError` type.
