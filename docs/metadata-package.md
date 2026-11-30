# Read and validate Iceberg metadata

Use `iceberg-typescript/metadata` to read and validate metadata. The metadata
entry point reads plain JSON and gzip-compressed files. It uses `bigint` to keep
all digits of a 64-bit integer. You can use it with TypeScript in Node.js,
Bun, Deno, and modern browsers.

## Install and parse metadata

Install `iceberg-typescript` from npm in your app.

```sh
npm install iceberg-typescript
```

```ts
import {
  parseMetadata, schemaFor, selectSnapshot,
} from 'iceberg-typescript/metadata';

const metadataUrl = 'https://warehouse.example.com/metadata/v1.metadata.json';
const response = await fetch(metadataUrl);
if (!response.ok) {
  throw new Error(`Metadata URL returned HTTP ${response.status}`);
}
const metadata = parseMetadata(new Uint8Array(await response.arrayBuffer()));

console.log(schemaFor(metadata).fields);
console.log(selectSnapshot(metadata)?.['snapshot-id']);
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

## Standalone metadata archive

For a metadata-only package, download `iceberg-meta-0.1.0.tgz` from the
[GitHub release](
https://github.com/Lakehouse-Typescript/iceberg-typescript/releases/tag/v0.1.0
).
Install it from the downloaded file and import from `iceberg-meta`.

```sh
npm install ./iceberg-meta-0.1.0.tgz
```
