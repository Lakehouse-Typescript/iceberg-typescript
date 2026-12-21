import assert from 'node:assert/strict';
import { mkdtemp, rm, symlink, unlink } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { fileURLToPath, pathToFileURL } from 'node:url';
import {
  CommitConflictError,
  LocalTable,
} from '../../dist/entrypoints/table.js';
import {
  LocalSnapshotCleanupError,
} from '../../dist/entrypoints/maintenance.js';
import { localFileIO } from '../../dist/entrypoints/storage.js';
import { cleanupFileKey } from '../../dist/io/files/identity.js';
import { readManifestList } from '../../dist/entrypoints/manifests.js';
import {
  planSnapshotFileCleanup,
} from '../../dist/maintenance/expiration/files.js';
import {
  fixtureEncryption,
  fixtureMasterKeyId,
} from '../encryption/encryption-fixture.mjs';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', required: true, type: 'long' }],
};
const cutoff = () => Date.now() + 1000;
const ids = async (table, options) =>
  (await Array.fromAsync(table.scan(options))).map((row) => row.id).sort();

async function tableFor(t, options = {}) {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-expiration-files-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  return LocalTable.create(root, schema, { formatVersion: 3, ...options });
}

test('cleanup identities preserve literal cloud object names', () => {
  const azure = 'abfss://container@account.dfs.core.windows.net/a%2Fb';
  const blob = 'wasbs://container@account.blob.core.windows.net/a%2Fb';
  assert.equal(cleanupFileKey(azure), cleanupFileKey(blob));
  assert.equal(
    cleanupFileKey('s3n://bucket/a%2Fb'),
    JSON.stringify(['s3:bucket', '/a%2Fb']),
  );
  assert.notEqual(
    cleanupFileKey('s3a://bucket/a%2Fb'),
    cleanupFileKey('s3://bucket/a/b'),
  );
  const custom = 'custom://bucket/a%2Fb?ref=version';
  assert.equal(cleanupFileKey(custom), custom);
});

test('expiration preserves files by default, including in transactions', async (
  t,
) => {
  for (const transactional of [false, true]) {
    let table = await tableFor(t, { properties: { 'gc.enabled': 'false' } });
    table = await table.append([{ id: 1n }]);
    const [original] = await table.planFiles();
    const manifestList = table.metadata.snapshots[0]['manifest-list'];
    table = await table.replacePartitions([{ id: 2n }]);
    await assert.rejects(
      table.expireSnapshots({ olderThan: cutoff(), cleanupLevel: 'all' }),
      /gc.enabled=true/,
    );
    await assert.rejects(
      table.expireSnapshots({ olderThan: cutoff(), cleanupLevel: 'invalid' }),
      { icebergCode: 'INVALID_ARGUMENT' },
    );
    if (transactional) {
      table = await table.transaction(async (tx) => {
        await tx.table.expireSnapshots({ olderThan: cutoff() });
        assert.ok((await localFileIO.size(original.file.path)) > 0n);
      });
    } else {
      table = await table.expireSnapshots({ olderThan: cutoff() });
    }
    assert.equal(table.metadata.snapshots.length, 1);
    assert.ok((await localFileIO.size(original.file.path)) > 0n);
    assert.ok((await localFileIO.size(manifestList)) > 0n);
    assert.deepEqual(await ids(table), [2n]);
  }
});

test('file cleanup protects objects reachable from tags and aliases', async (
  t) => {
  let table = await tableFor(t, { formatVersion: 2 });
  table = await table.append([{ id: 1n }], { format: 'avro' });
  const first = table.metadata.snapshots[0];
  const [original] = await table.planFiles();
  table = await table.setRef('release', first['snapshot-id'], 'tag');
  table = await table.replacePartitions([{ id: 2n }], { format: 'avro' });
  const alias = join(table.directory, 'alias.avro');
  await symlink(fileURLToPath(original.file.path), alias);
  table = await table.appendFiles([
    await table.describeDataFile(pathToFileURL(alias).href),
  ]);
  const dropped = table.metadata.snapshots[1]['manifest-list'];
  const options = { olderThan: cutoff(), cleanupLevel: 'all' };
  table = await table.expireSnapshots(options);
  assert.deepEqual(await ids(table, { ref: 'release' }), [1n]);
  assert.ok((await localFileIO.size(first['manifest-list'])) > 0n);
  await assert.rejects(localFileIO.read(dropped), { code: 'ENOENT' });
  table = await table.removeRef('release');
  table = await table.expireSnapshots(options);
  await assert.rejects(localFileIO.read(first['manifest-list']), {
    code: 'ENOENT',
  });
  assert.ok((await localFileIO.size(original.file.path)) > 0n);
  assert.deepEqual(await ids(table), [1n, 2n]);
});

test(
  'cleans up reachable candidates when an expired manifest or manifest list is already gone',
  async (t) => {
    for (const missing of ['list', 'manifest']) {
      let table = await tableFor(t, { formatVersion: 2 });
      table = await table.append([{ id: 1n }]);
      const first = table.metadata.snapshots[0];
      const firstManifest = readManifestList(
        await localFileIO.read(first['manifest-list']),
      )[0];
      table = await table.replacePartitions([{ id: 2n }]);
      const [second] = await table.planFiles();
      table = await table.replacePartitions([{ id: 3n }]);
      await unlink(
        new URL(
          missing === 'list' ? first['manifest-list'] : firstManifest.path,
        ),
      );
      table = await table.expireSnapshots({
        olderThan: cutoff(),
        cleanupLevel: 'all',
      });
      assert.equal(table.metadata.snapshots.length, 1);
      assert.deepEqual(await ids(table), [3n]);
      await assert.rejects(localFileIO.read(second.file.path), {
        code: 'ENOENT',
      });
    }
  },
);

test(
  'fails before publishing expiration if a retained snapshot shares a missing manifest',
  async (t) => {
    let table = await tableFor(t, { formatVersion: 2 });
    table = await table.append([{ id: 1n }]);
    const first = table.metadata.snapshots[0];
    const [shared] = readManifestList(
      await localFileIO.read(first['manifest-list']),
    );
    table = await table.append([{ id: 2n }]);
    await unlink(new URL(shared.path));
    await assert.rejects(
      table.expireSnapshots({ olderThan: cutoff(), cleanupLevel: 'all' }),
      { code: 'ENOENT' },
    );
    assert.equal(
      (await table.refresh()).metadataLocation,
      table.metadataLocation,
    );
    assert.ok((await localFileIO.size(first['manifest-list'])) > 0n);
  },
);

test(
  'reads shared manifests once while protecting the content of retained snapshots',
  async (t) => {
    for (const formatVersion of [1, 2]) {
      let table = await tableFor(t, {
        formatVersion,
        properties: { 'commit.manifest-merge.enabled': 'false' },
      });
      table = await table.append([{ id: 1n }], { format: 'avro' });
      const [original] = await table.planFiles();
      table = await table.append([{ id: 2n }], { format: 'avro' });
      const snapshots = table.metadata.snapshots;
      const manifests = await Promise.all(
        snapshots.map(async (snapshot) =>
          readManifestList(
            await localFileIO.read(snapshot['manifest-list']),
          ).map((manifest) => manifest.path),
        ),
      );
      const history =
        formatVersion === 1
          ? snapshots.map(({ 'manifest-list': _list, ...snapshot }, index) => ({
              ...snapshot,
              manifests: manifests[index],
            }))
          : snapshots;
      const before = { ...table.metadata, snapshots: history };
      const reads = [];
      const io = {
        async read(path) {
          reads.push(path);
          return localFileIO.read(path);
        },
      };
      const { retained } = await planSnapshotFileCleanup(
        io,
        {
          before,
          snapshotIds: [history[0]['snapshot-id']],
          level: 'all',
          encryption: undefined,
        },
        { ...before, snapshots: [history[1]] },
      );
      assert.deepEqual(
        reads.filter((path) => manifests[1].includes(path)),
        manifests[1],
      );
      assert.ok(retained.has(original.file.path));
      assert.ok(retained.has(manifests[0][0]));
    }
  },
);

test(
  'defers encrypted file cleanup until a local transaction publishes',
  async (t) => {
    let table = await tableFor(t, {
      properties: { 'encryption.key-id': fixtureMasterKeyId },
    });
    const encryption = fixtureEncryption;
    table = await table.append([{ id: 1n }], { encryption });
    const [original] = await table.planFiles({ encryption });
    table = await table.replacePartitions([{ id: 2n }], { encryption });
    const options = { olderThan: cutoff(), cleanupLevel: 'all' };
    await assert.rejects(
      table.expireSnapshots(options),
      /Encrypted manifest lists require/,
    );
    assert.equal(
      (await table.refresh()).metadataLocation,
      table.metadataLocation,
    );
    await assert.rejects(
      table.transaction(async (tx) => {
        await tx.table.expireSnapshots({ ...options, encryption });
        assert.ok((await localFileIO.size(original.file.path)) > 0n);
        throw new Error('abort cleanup');
      }),
      /abort cleanup/,
    );
    assert.ok((await localFileIO.size(original.file.path)) > 0n);
    const cleaned = await table.transaction(async (tx) => {
      await tx.table.expireSnapshots({ ...options, encryption });
      assert.ok((await localFileIO.size(original.file.path)) > 0n);
    });
    await assert.rejects(localFileIO.read(original.file.path), {
      code: 'ENOENT',
    });
    assert.deepEqual(await ids(cleaned, { encryption }), [2n]);
  },
);

test(
  'declines file deletion when garbage collection is disabled or expiration loses the commit',
  async (t) => {
    let table = await tableFor(t, { properties: { 'gc.enabled': 'false' } });
    table = await table.append([{ id: 1n }]);
    const [original] = await table.planFiles();
    table = await table.replacePartitions([{ id: 2n }]);
    const options = { olderThan: cutoff(), cleanupLevel: 'all' };
    await assert.rejects(table.expireSnapshots(options), /gc.enabled=true/);
    assert.equal(
      (await table.refresh()).metadataLocation,
      table.metadataLocation,
    );
    table = await table.updateProperties({ 'gc.enabled': 'true' });
    const current = await table.append([{ id: 3n }]);
    await assert.rejects(table.expireSnapshots({ ...options, retries: 0 }), CommitConflictError);
    assert.ok((await localFileIO.size(original.file.path)) > 0n);
    assert.deepEqual(await ids(current), [2n, 3n]);
  },
);

test(
  'keeps files and appended rows when expiration overlaps an append',
  { timeout: 5_000 },
  async (t) => {
    let table = await tableFor(t);
    table = await table.append([{ id: 1n }]);
    const [firstFile] = await table.planFiles();
    table = await table.replacePartitions([{ id: 2n }]);
    const expirationSaveStarted = Promise.withResolvers();
    const releaseExpirationSave = Promise.withResolvers();
    t.after(() => releaseExpirationSave.resolve());
    const originalSave = table.save;
    let pauseExpiration = true;
    t.mock.method(table, 'save', async (metadata, persistSnapshot, control) => {
      if (pauseExpiration && metadata.snapshots?.length === 1) {
        pauseExpiration = false;
        expirationSaveStarted.resolve();
        await releaseExpirationSave.promise;
      }
      return originalSave.call(table, metadata, persistSnapshot, control);
    });

    const expiring = table.expireSnapshots({
      olderThan: cutoff(),
      cleanupLevel: 'all',
      retries: 0,
    });
    const rejected = assert.rejects(expiring, CommitConflictError);
    try {
      await expirationSaveStarted.promise;
      const appended = await table.append([{ id: 3n }]);
      releaseExpirationSave.resolve();
      await rejected;

      const refreshed = await table.refresh();
      assert.equal(refreshed.metadataLocation, appended.metadataLocation);
      assert.deepEqual(await ids(refreshed), [2n, 3n]);
      assert.ok((await localFileIO.size(firstFile.file.path)) > 0n);
    } finally {
      releaseExpirationSave.resolve();
    }
  },
);

test(
  'reports pending files separately from a successful expiration commit',
  async (t) => {
    let table = await tableFor(t);
    table = await table.append([{ id: 1n }]);
    const [original] = await table.planFiles();
    const manifestList = table.metadata.snapshots[0]['manifest-list'];
    table = await table.replacePartitions([{ id: 2n }]);
    const path = fileURLToPath(original.file.path);
    const deleteFile = localFileIO.delete;
    t.mock.method(localFileIO, 'delete', async (location) => {
      if (location === path) {
        throw new Error('fixture unlink failed');
      }
      await deleteFile(location);
    });
    let published;
    await assert.rejects(
      table.expireSnapshots({ olderThan: cutoff(), cleanupLevel: 'all' }),
      (error) => {
        assert.ok(error instanceof LocalSnapshotCleanupError);
        assert.deepEqual(error.pendingFiles, [path]);
        assert.match(error.errors[0].message, /fixture unlink failed/);
        published = error.metadataLocation;
        return true;
      },
    );
    const latest = await table.refresh();
    assert.equal(latest.metadataLocation, published);
    assert.equal(latest.metadata.snapshots.length, 1);
    assert.deepEqual(await ids(latest), [2n]);
    assert.ok((await localFileIO.size(original.file.path)) > 0n);
    await assert.rejects(localFileIO.read(manifestList), { code: 'ENOENT' });
  },
);
