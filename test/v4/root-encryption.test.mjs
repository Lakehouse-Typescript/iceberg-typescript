import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { fixtureEncryption, fixtureMasterKeyId }
  from '../encryption/encryption-fixture.mjs';
import { unwrapRootManifestKey } from '../../dist/encryption/index.js';
import { current, schema, values } from './snapshot-fixture.mjs';

test('stores v4 root key metadata on the snapshot', async (t) => {
  const path = await mkdtemp(join(tmpdir(), 'iceberg-v4-root-encryption-'));
  t.after(() => rm(path, { recursive: true, force: true }));
  let table = await LocalTable.create(path, schema, {
    formatVersion: 4,
    properties: { 'encryption.key-id': fixtureMasterKeyId },
  });
  table = await table.append(values([1]), { encryption: fixtureEncryption });
  const snapshot = current(table);
  assert.equal(snapshot['key-id'], undefined);
  assert.ok(snapshot['encrypted-key-metadata']);
  const keys = table.metadata['encryption-keys'];
  assert.equal(keys.length, 1);
  assert.equal(snapshot['encrypted-by-id'], keys[0]['key-id']);
  const key = await unwrapRootManifestKey(
    table.metadata, snapshot['encrypted-key-metadata'],
    snapshot['encrypted-by-id'], fixtureEncryption,
  );
  assert.ok(key.length);
  assert.deepEqual(
    await Array.fromAsync(table.scan({ encryption: fixtureEncryption })),
    values([1]),
  );
  await assert.rejects(async () => Array.fromAsync(table.scan()));
  table = await table.append(values([2]), { encryption: fixtureEncryption });
  assert.deepEqual(
    await Array.fromAsync(table.scan({ encryption: fixtureEncryption })),
    values([1, 2]),
  );
});

test('rejects a wrapping key ID without encrypted metadata', async (t) => {
  const path = await mkdtemp(join(tmpdir(), 'iceberg-v4-root-validation-'));
  t.after(() => rm(path, { recursive: true, force: true }));
  let table = await LocalTable.create(path, schema, { formatVersion: 4 });
  table = await table.append(values([1]));
  const metadata = structuredClone(table.metadata);
  metadata.snapshots[0]['encrypted-by-id'] = 'missing';
  const { parseMetadataObject } = await import('../../dist/metadata/index.js');
  assert.throws(() => parseMetadataObject(metadata), /encrypted-by-id/);
});
