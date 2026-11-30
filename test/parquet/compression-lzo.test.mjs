import assert from 'node:assert/strict';
import { test } from 'node:test';
import { decodeParquet } from '../../dist/entrypoints/parquet.js';
import {
  parquetFixture,
  parquetV1Page,
} from './parquet-fixtures.mjs';

const shape = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'value', type: 'int', required: true }],
};
const physicalSchema = [
  { field_1: 1, field_3: 0, field_4: 'value', field_9: 1 },
];

test('reads Parquet LZO pages with raw LZO1X data', async () => {
  const plain = Buffer.from([42, 0, 0, 0]);
  const compressed = Buffer.from([17 + plain.length, ...plain, 17, 0, 0]);
  const file = parquetFixture(
    physicalSchema,
    [{
      path: ['value'],
      type: 1,
      codec: 3,
      pages: [parquetV1Page(compressed, 1, 0, plain.length)],
    }],
    1,
  );

  assert.deepEqual(await decodeParquet(file, shape), [{ value: 42 }]);
});

test('reports malformed Parquet LZO pages as corrupt data', async () => {
  const file = parquetFixture(
    physicalSchema,
    [{
      path: ['value'],
      type: 1,
      codec: 3,
      pages: [parquetV1Page(Buffer.from([18, 42]), 1, 0, 1)],
    }],
    1,
  );

  await assert.rejects(decodeParquet(file, shape), /Truncated LZO block/);
});
