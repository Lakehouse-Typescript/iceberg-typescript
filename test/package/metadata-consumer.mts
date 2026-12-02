import {
  createMetadata,
  getIcebergErrorCode,
  parseIcebergJson,
  parseMetadata,
  schemaFor,
  selectSnapshot,
  stringifyIcebergJson,
} from 'iceberg-meta';
import type { Schema, TableMetadata } from 'iceberg-meta';

const schema: Schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'long', required: true }],
};
const metadata: TableMetadata = createMetadata(
  's3://warehouse/events',
  schema,
  { formatVersion: 3 },
);
const plain = stringifyIcebergJson(metadata);
const compressed = new Blob([plain])
  .stream()
  .pipeThrough(new CompressionStream('gzip'));
const bytes = new Uint8Array(await new Response(compressed).arrayBuffer());
for (const input of [plain, bytes]) {
  const parsed = parseMetadata(input, { strictSchemaVersion: true });
  if (
    parsed.location !== metadata.location ||
    parsed['format-version'] !== 3 ||
    schemaFor(parsed).fields[0]?.type !== 'long' ||
    selectSnapshot(parsed) !== undefined
  ) {
    throw new Error('Incorrect metadata');
  }
}
try {
  parseMetadata('{');
  throw new Error('Expected malformed metadata to fail');
} catch (error) {
  if (!(error instanceof Error) ||
      error.message !== 'Malformed table metadata' ||
      getIcebergErrorCode(error) !== 'INVALID_METADATA') {
    throw error;
  }
}
const long = 9_007_199_254_740_993n;
if (parseIcebergJson(stringifyIcebergJson(long)) !== long) {
  throw new Error('Lost Iceberg long precision');
}

try {
  parseMetadata(bytes.subarray(0, -4));
  throw new Error('Accepted truncated gzip metadata');
} catch (error) {
  if (
    !(error instanceof Error) ||
    error.message === 'Accepted truncated gzip metadata'
  ) {
    throw error;
  }
}
