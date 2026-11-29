import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { LocalTable } from '../../dist/entrypoints/table.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'id', type: 'long', required: true },
    { id: 2, name: 'region', type: 'string', required: false },
  ],
};

const spec = {
  'spec-id': 0,
  fields: [
    { 'source-id': 2, 'field-id': 1000, name: 'region', transform: 'identity' },
  ],
};

const row = (id, region = null) => ({ id: BigInt(id), region });

const ids = async (table, options) =>
  (await Array.fromAsync(table.scan({ columns: ['id'], ...options })))
    .map(({ id }) => id)
    .sort((left, right) => Number(left - right));

const head = (table) => table.metadata['current-snapshot-id'];

const latest = (table) => table.metadata.snapshots.at(-1);

async function local(t, options) {
  const path = await mkdtemp(join(tmpdir(), 'iceberg-cherry-pick-'));
  t.after(() => rm(path, { recursive: true, force: true }));
  return LocalTable.create(path, schema, options);
}

export { head, ids, latest, local, row, schema, spec };
