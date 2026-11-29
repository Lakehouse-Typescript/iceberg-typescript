import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { fixtureMasterKeyId } from '../encryption/encryption-fixture.mjs';

const cachesLocalFiles = !process.versions.deno;

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'id', type: 'long', required: true },
    { id: 2, name: 'padding', type: 'string', required: true },
    { id: 3, name: 'score', type: 'int', required: true },
    { id: 4, name: 'tail', type: 'string', required: true },
  ],
};

const rows = Array.from({ length: 80 }, (_, index) => ({
  id: BigInt(index),
  score: index + 10,
  padding: 'p'.repeat(512),
  tail: 't'.repeat(512),
}));

async function createTable(t, encryption) {
  const directory = await mkdtemp(
    join(tmpdir(), 'iceberg-parquet-range-failure-'),
  );
  t.after(() => rm(directory, { recursive: true, force: true }));
  const created = await LocalTable.create(directory, schema, {
    formatVersion: 3,
    properties: {
      'write.parquet.compression-codec': 'uncompressed',
      'parquet.enable.dictionary': 'false',
      ...(encryption && { 'encryption.key-id': fixtureMasterKeyId }),
    },
  });
  const table = await created.append(rows, { encryption });
  const [{ file }] = await table.planFiles({ encryption });
  return { table, file };
}

export { cachesLocalFiles, createTable, rows, schema };
