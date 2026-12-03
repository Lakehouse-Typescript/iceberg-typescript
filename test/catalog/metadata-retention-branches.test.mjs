import assert from 'node:assert/strict';
import {
  mkdtemp,
  realpath,
  rm,
  stat,
  symlink,
  writeFile,
} from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { LocalTable } from '../../dist/entrypoints/table.js';
import {
  assertLocalMetadataPresent,
  cleanupJobs,
  cleanupPointers,
  deleteUnreferencedMetadata,
  deleteUnreferencedRemoteMetadata,
  metadataCleanupCandidates,
  metadataPointerPaths,
  metadataReferences,
  planMetadataRemovals,
  retainedMetadataPaths,
} from '../../dist/catalog/sql/maintenance/retention.js';

test('metadata path helpers handle optional pointer fields', () => {
  assert.deepEqual(retainedMetadataPaths([
    {},
    { 'metadata-log': [{ 'metadata-file': 'v1.metadata.json' }] },
  ]), new Set(['v1.metadata.json']));
  assert.deepEqual([...metadataPointerPaths([
    { metadata_location: 'current', previous_metadata_location: null },
    { metadata_location: 1, previous_metadata_location: 'previous' },
    { metadata_location: null, previous_metadata_location: false },
  ])], ['current', 'previous']);
});

test('cleanup pointers and jobs validate row shapes', () => {
  assert.deepEqual(cleanupPointers([
    {
      metadata_location: 'current',
      previous_metadata_location: null,
    },
    {
      metadata_location: 'view',
      previous_metadata_location: 'current',
      iceberg_type: 'VIEW',
    },
  ]), [
    { location: 'current', previous: null, table: true },
    { location: 'view', previous: 'current', table: false },
  ]);
  assert.throws(
    () => cleanupPointers([{ metadata_location: 1 }]),
    { icebergCode: 'INVALID_METADATA' },
  );

  assert.deepEqual(cleanupJobs([
    {
      object_key: 'key-a',
      location: 's3://bucket/table/v1.metadata.json',
      table_uuid: null,
      table_location: 's3://bucket/table',
      version: null,
      modified_ms: null,
    },
    {
      object_key: 'key-b',
      location: 's3://bucket/table/v2.metadata.json',
      table_uuid: 'table-id',
      table_location: 's3://bucket/table',
      version: 'version-2',
      modified_ms: 123,
    },
  ]), [
    {
      key: 'key-a',
      path: 's3://bucket/table/v1.metadata.json',
      uuid: null,
      tableLocation: 's3://bucket/table',
    },
    {
      key: 'key-b',
      path: 's3://bucket/table/v2.metadata.json',
      uuid: 'table-id',
      tableLocation: 's3://bucket/table',
      file: {
        path: 's3://bucket/table/v2.metadata.json',
        version: 'version-2',
        lastModifiedMs: 123,
      },
    },
  ]);
  assert.throws(
    () => cleanupJobs([{ object_key: 1 }]),
    { icebergCode: 'INVALID_METADATA' },
  );
  assert.throws(
    () => cleanupJobs([{
      object_key: 'key',
      location: 's3://bucket/table/v1.metadata.json',
      table_uuid: null,
      table_location: 's3://bucket/table',
      version: 'version',
      modified_ms: Number.NaN,
    }]),
    { icebergCode: 'INVALID_METADATA' },
  );
});

test('metadata cleanup candidates omit retained paths', () => {
  const removed = 's3://warehouse/ns/table/v1.metadata.json';
  const retained = 's3://warehouse/ns/table/v2.metadata.json';
  const before = {
    'table-uuid': 'ABCDEF',
    location: 's3://warehouse/ns/table',
    'metadata-log': [
      { 'metadata-file': removed },
      { 'metadata-file': retained },
      { 'metadata-file': '/local/table/v3.metadata.json' },
    ],
  };
  const after = {
    properties: { 'write.metadata.delete-after-commit.enabled': 'TRUE' },
    'metadata-log': [{ 'metadata-file': retained }],
  };

  const candidates = metadataCleanupCandidates('catalog', [
    { before, after },
    { before, after: { properties: {} } },
    { before: { location: before.location }, after },
  ]);
  assert.equal(candidates.length, 1);
  assert.deepEqual(candidates[0].slice(1), [
    'catalog', removed, 'abcdef', before.location,
  ]);
  assert.deepEqual(
    metadataReferences([removed], after),
    metadataReferences([removed, retained]),
  );
  assert.deepEqual(metadataReferences([], undefined), new Set());

  const withoutUuid = metadataCleanupCandidates('catalog', [{
    before: {
      location: before.location,
      'metadata-log': [{ 'metadata-file': removed }],
    },
    after,
  }]);
  assert.equal(withoutUuid[0][3], null);
});

test('metadata removal planning skips disabled and empty histories', async () => {
  const disabled = await planMetadataRemovals([
    { before: {}, after: { properties: {} } },
  ], new Set(), {});
  const noHistory = await planMetadataRemovals([
    {
      before: {},
      after: {
        properties: { 'write.metadata.delete-after-commit.enabled': 'true' },
      },
    },
  ], new Set(), {});
  assert.deepEqual(disabled, { local: [], remote: [] });
  assert.deepEqual(noHistory, { local: [], remote: [] });
});

test('local cleanup planning checks metadata identity and skips stale files', async (t) => {
  const dir = await mkdtemp(join(tmpdir(), 'iceberg-local-metadata-plan-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const table = await LocalTable.create(join(dir, 'table'), {
    type: 'struct',
    'schema-id': 0,
    fields: [{ id: 1, name: 'id', type: 'int', required: true }],
  });
  const before = {
    ...table.metadata,
    'metadata-log': [{ 'metadata-file': table.metadataLocation }],
  };
  const after = {
    ...table.metadata,
    properties: {
      ...table.metadata.properties,
      'write.metadata.delete-after-commit.enabled': 'true',
    },
  };
  const current = await planMetadataRemovals(
    [{ before, after }], new Set(), {},
  );
  assert.equal(current.local.length, 1);

  const missingPath = join(dir, 'missing.metadata.json');
  const missing = await planMetadataRemovals([{
    before: {
      ...before,
      'metadata-log': [{ 'metadata-file': missingPath }],
    },
    after,
  }], new Set(), {});
  assert.deepEqual(missing.local, []);

  const brokenPath = join(dir, 'broken.metadata.json');
  await writeFile(brokenPath, '{}');
  const broken = await planMetadataRemovals([{
    before: {
      ...before,
      'metadata-log': [{ 'metadata-file': brokenPath }],
    },
    after,
  }], new Set(), {});
  assert.deepEqual(broken.local, []);
});

test('remote cleanup skips invalid listings and tolerates stale storage', async () => {
  const location = 's3://bucket/table/v1.metadata.json';
  const changes = [{
    before: {
      'table-uuid': 'table-id',
      location: 's3://bucket/table',
      'metadata-log': [{ 'metadata-file': location }],
    },
    after: {
      properties: { 'write.metadata.delete-after-commit.enabled': 'true' },
    },
  }];
  const invalidListings = [
    { path: 'relative', version: 'v1', lastModifiedMs: 0 },
    { path: location, lastModifiedMs: 0 },
    { path: location, version: '*', lastModifiedMs: 0 },
    { path: location, version: 'v1', lastModifiedMs: Number.NaN },
  ];
  const invalid = await planMetadataRemovals(changes, new Set(), {
    async *listFiles() {
      yield* invalidListings;
    },
    async deleteFileIfUnchanged() {
      return false;
    },
  });
  assert.deepEqual(invalid.remote, []);

  const unavailable = await planMetadataRemovals(changes, new Set(), {
    async *listFiles() {
      yield* [];
      throw new Error('listing unavailable');
    },
    async deleteFileIfUnchanged() {
      return false;
    },
  });
  assert.deepEqual(unavailable.remote, []);

  const stale = await planMetadataRemovals(changes, new Set(), {
    async *listFiles() {
      yield { path: location, version: 'v1', lastModifiedMs: 0 };
    },
    async read() {
      throw new Error('stale listing');
    },
    async deleteFileIfUnchanged() {
      return false;
    },
  });
  assert.deepEqual(stale.remote, []);
});

test('metadata deletion protects references and ignores stale identities', async (t) => {
  const dir = await mkdtemp(join(tmpdir(), 'iceberg-metadata-delete-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const path = join(dir, 'v1.metadata.json');
  await writeFile(path, '{}');
  const identity = await stat(path, { bigint: true });
  const target = await realpath(path);
  const removal = {
    path,
    target,
    dev: identity.dev,
    ino: identity.ino,
  };

  deleteUnreferencedMetadata([removal], [path]);
  await stat(path);
  deleteUnreferencedMetadata([{ ...removal, ino: removal.ino + 1n }], []);
  await stat(path);
  deleteUnreferencedMetadata([removal], []);
  await assert.rejects(stat(path));

  const missing = join(dir, 'missing.metadata.json');
  deleteUnreferencedMetadata([{
    path: missing,
    target: missing,
    dev: 0n,
    ino: 0n,
  }], [missing]);
});

test('remote deletion ignores retained objects and best-effort failures', async () => {
  const path = 's3://bucket/table/v1.metadata.json';
  const removal = {
    key: metadataReferences([path]).values().next().value,
    file: { path, version: 'v1', lastModifiedMs: 0 },
  };
  let deletes = 0;
  await deleteUnreferencedRemoteMetadata({
    async deleteFileIfUnchanged() {
      deletes++;
      throw new Error('conditional delete failed');
    },
  }, [removal], [path]);
  assert.equal(deletes, 0);
  await deleteUnreferencedRemoteMetadata({
    async deleteFileIfUnchanged() {
      deletes++;
      throw new Error('conditional delete failed');
    },
  }, [removal], []);
  assert.equal(deletes, 1);
});

test('assertLocalMetadataPresent checks registered files', async (t) => {
  const dir = await mkdtemp(join(tmpdir(), 'iceberg-metadata-retention-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const present = join(dir, 'v1.metadata.json');
  await writeFile(present, '{}');
  assert.doesNotThrow(() => assertLocalMetadataPresent(present));
  assert.throws(
    () => assertLocalMetadataPresent(join(dir, 'missing.metadata.json')),
    { icebergCode: 'FILE_NOT_FOUND' },
  );

  const loop = join(dir, 'loop');
  await symlink('loop', loop);
  assert.throws(() => assertLocalMetadataPresent(loop));
  assert.throws(() => deleteUnreferencedMetadata([], [loop]));
});
