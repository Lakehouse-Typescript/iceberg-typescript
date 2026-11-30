# iceberg-meta

Use `iceberg-meta` to read Iceberg metadata and check that it is valid. The
package reads plain JSON and gzip-compressed files. It uses `bigint` to keep
all digits of a 64-bit integer. You can use it with TypeScript in Node.js,
Bun, Deno, and modern browsers.

## Install and parse metadata

Install the release tarball in your app's directory.

```sh
npm install /path/to/iceberg-meta-0.1.0-rc.1.tgz
```

```ts
import { parseMetadata, schemaFor, selectSnapshot } from 'iceberg-meta';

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

For the browser, use the package's browser export or serve `dist/browser.js`
as an ES module. Use a browser with Web Crypto, `JSON.rawJSON`, and the
`context.source` field in the `JSON.parse` reviver. This field lets the parser
preserve the original text of large integers.

## Handle validation errors

Use `getIcebergErrorCode(error)` to identify a validation error. Codes include
`INVALID_METADATA` and `UNSUPPORTED_FEATURE`. The parser keeps the original
details, including the message and `SyntaxError` type.

To connect to a catalog or work with table rows, use `iceberg-typescript`.
