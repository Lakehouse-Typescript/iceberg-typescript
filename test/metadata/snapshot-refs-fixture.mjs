import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { LocalTable } from '../../dist/entrypoints/table.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'long', required: true }],
};

const row = (id) => ({ id: BigInt(id) });

const read = async (table, options) =>
  (await Array.fromAsync(table.scan(options))).sort((left, right) =>
    Number(left.id - right.id),
  );

async function create(t, formatVersion = 3) {
  const path = await mkdtemp(join(tmpdir(), 'iceberg-snapshot-refs-'));
  t.after(() => rm(path, { recursive: true, force: true }));
  return LocalTable.create(path, schema, { formatVersion });
}

export { create, read, row, schema };
