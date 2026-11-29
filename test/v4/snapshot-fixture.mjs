import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { localFileIO } from '../../dist/entrypoints/storage.js';
import { decodeV4Manifest } from '../../dist/manifests/v4/codec.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'int', required: true }],
};

const values = (ids) => ids.map((id) => ({ id }));

const current = (table) =>
  table.metadata.snapshots.find(
    (snapshot) =>
      snapshot['snapshot-id'] === table.metadata['current-snapshot-id'],
  );

const ids = async (table, options) =>
  (await Array.fromAsync(table.scan(options)))
    .map((row) => row.id)
    .sort((a, b) => a - b);

async function create(t, formatVersion) {
  const path = await mkdtemp(join(tmpdir(), 'iceberg-v4-snapshot-'));
  t.after(() => rm(path, { recursive: true, force: true }));
  return LocalTable.create(path, schema, {
    formatVersion,
    properties: { 'commit.manifest-merge.enabled': 'false' },
  });
}

async function root(table) {
  const snapshot = current(table);
  assert.equal(snapshot['manifest-list'], undefined);
  assert.ok(snapshot['root-manifest'].endsWith('.parquet'));
  return decodeV4Manifest(await localFileIO.read(snapshot['root-manifest']));
}

export { create, current, ids, root, schema, values };
