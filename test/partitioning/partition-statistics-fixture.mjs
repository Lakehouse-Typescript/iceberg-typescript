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

const partitionSpec = {
  'spec-id': 0,
  fields: [
    { 'source-id': 2, 'field-id': 1000, name: 'region', transform: 'identity' },
  ],
};

async function createTable(t, options = {}) {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-partition-stats-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const { properties, ...settings } = options;
  return LocalTable.create(directory, schema, {
    formatVersion: 2,
    partitionSpec,
    properties: {
      'commit.manifest-merge.enabled': 'false',
      'commit.retry.min-wait-ms': '0',
      ...properties,
    },
    ...settings,
  });
}

const snapshotId = (table) => table.metadata['current-snapshot-id'];

export { createTable, partitionSpec, schema, snapshotId };
