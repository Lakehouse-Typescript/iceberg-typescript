import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { LocalTable } from '../../dist/entrypoints/table.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'id', type: 'long', required: true },
    { id: 2, name: 'region', type: 'string', required: true },
  ],
};

const partitionSpec = {
  'spec-id': 0,
  fields: [
    { 'source-id': 2, 'field-id': 1000, name: 'region', transform: 'identity' },
  ],
};

const row = (id, region = 'east') => ({ id: BigInt(id), region });

const compare = (left, right) => {
  if (left.id < right.id) {
    return -1;
  }
  if (left.id > right.id) {
    return 1;
  }
  return 0;
};

async function createTable(t, formatVersion) {
  const directory = await mkdtemp(
    join(tmpdir(), 'iceberg-targeted-compaction-'),
  );
  t.after(() => rm(directory, { force: true, recursive: true }));
  return LocalTable.create(directory, schema, { formatVersion, partitionSpec });
}

export { compare, createTable, row, schema };
