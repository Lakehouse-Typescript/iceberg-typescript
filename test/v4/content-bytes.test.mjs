import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { LocalTable } from '../../dist/entrypoints/table.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'text', type: 'string', required: false },
    { id: 2, name: 'image', type: 'binary', required: false },
    { id: 3, name: 'payload', type: 'variant', required: false },
  ],
};

for (const format of ['avro', 'orc', 'parquet']) {
  test(`v4 writes content bytes for ${format} data files`, async (t) => {
    const location = await mkdtemp(join(tmpdir(), 'iceberg-v4-bytes-'));
    t.after(() => rm(location, { force: true, recursive: true }));
    const table = await LocalTable.create(location, schema, {
      formatVersion: 4,
    });
    const variant = {
      metadata: Uint8Array.of(1, 0, 0),
      value: Uint8Array.of(0),
    };
    const input = [
      { text: 'aé🌻', image: Uint8Array.of(1, 2), payload: variant },
      { text: null, image: Uint8Array.of(3), payload: null },
    ];
    const written = await table.append(input, { format, maxBufferedRows: 1 });
    const [{ file }] = await written.planFiles();
    assert.deepEqual(
      file.totalBytes,
      new Map([
        [1, 7n],
        [2, 3n],
        [3, 4n],
      ]),
    );
  });
}
