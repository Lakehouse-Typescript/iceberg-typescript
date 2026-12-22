import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  decodeParquet,
  decodeParquetFile,
  encodeParquet,
} from 'iceberg-typescript/parquet';

test('does not project unannotated Parquet binary as a string', async () => {
  const schema = {
    type: 'struct',
    'schema-id': 0,
    fields: [{ id: 1, name: 'value', type: 'binary', required: true }],
  };
  const strings = {
    ...schema,
    fields: [{ ...schema.fields[0], type: 'string' }],
  };
  const bytes = Buffer.from(
    encodeParquet(schema, [{ value: Buffer.from('text') }]),
  );
  const file = {
    size: bytes.length,
    async read(offset, length) {
      return bytes.subarray(offset, offset + length);
    },
  };
  await assert.rejects(decodeParquet(bytes, strings), {
    icebergCode: 'INVALID_ARGUMENT',
  });
  await assert.rejects(Array.fromAsync(decodeParquetFile(file, strings)), {
    icebergCode: 'INVALID_ARGUMENT',
  });
});
