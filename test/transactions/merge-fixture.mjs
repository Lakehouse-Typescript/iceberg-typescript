import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { LocalTable } from '../../dist/entrypoints/table.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  'identifier-field-ids': [1],
  fields: [
    { id: 1, name: 'id', type: 'long', required: true },
    { id: 2, name: 'region', type: 'string', required: false },
    { id: 3, name: 'value', type: 'int', required: true },
  ],
};

const row = (id, region, value) => ({ id: BigInt(id), region, value });

const read = async (table, options) =>
  (await Array.fromAsync(table.scan(options))).sort((a, b) => {
    if (a.id < b.id) {
      return -1;
    }
    if (a.id > b.id) {
      return 1;
    }
    return 0;
  });

const snapshot = (table) => table.metadata['current-snapshot-id'];

async function local(t, options = {}, input = schema) {
  const path = await mkdtemp(join(tmpdir(), 'iceberg-merge-'));
  t.after(() => rm(path, { recursive: true, force: true }));
  return LocalTable.create(path, input, options);
}

export { local, read, row, schema, snapshot };
