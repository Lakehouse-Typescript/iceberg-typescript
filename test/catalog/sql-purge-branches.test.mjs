import assert from 'node:assert/strict';
import { link, mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { localFileIO } from '../../dist/entrypoints/storage.js';
import {
  purgeMetadataReferences,
  purgeMetastoreTable,
} from '../../dist/catalog/sql/maintenance/purge.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'int', required: true }],
};

async function localTable(t) {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-sql-purge-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const empty = await LocalTable.create(join(directory, 'table'), schema);
  return { directory, table: await empty.append([{ id: 1 }, { id: 2 }]) };
}

test('purge metadata references match local identities and remote aliases',
  async (t) => {
    const directory = await mkdtemp(join(tmpdir(), 'iceberg-purge-links-'));
    t.after(() => rm(directory, { recursive: true, force: true }));
    const path = join(directory, 'current.metadata.json');
    const alias = join(directory, 'alias.metadata.json');
    await writeFile(path, '{}');
    await link(path, alias);

    const local = purgeMetadataReferences(localFileIO, {}, path);
    assert.equal(local.checkLocal, true);
    assert.equal(local.shares([{
      metadata_location: alias,
      previous_metadata_location: null,
    }]), true);
    assert.equal(
      local.shares([{
        metadata_location: join(directory, 'other.json'),
        previous_metadata_location: null,
      }]),
      false,
    );

    const remote = purgeMetadataReferences(
      { read: async () => new Uint8Array() },
      { 'metadata-log': [] },
      'S3://bucket/table/current.metadata.json',
    );
    assert.equal(remote.remoteAliasesComplete, true);
    assert.equal(
      remote.shares([{
        metadata_location: 'S3A://bucket/table/current.metadata.json',
        previous_metadata_location: null,
      }]),
      true,
    );

    const root = purgeMetadataReferences(
      { read: async () => new Uint8Array() },
      {},
      's3://bucket',
    );
    assert.equal(root.remoteAliasesComplete, false);
  });

test('falls back from bulk purge and reports only files that remain', async (t) => {
  const { directory, table } = await localTable(t);
  const bulkCalls = [];
  const deleted = [];
  const controller = new AbortController();
  let planned = [];
  const missing = { code: 'ENOENT' };
  const failure = new Error('delete failed');
  const purgeIO = {
    ...localFileIO,
    async deleteFiles(files, signal) {
      bulkCalls.push({ files, signal });
      throw new Error('bulk delete unavailable');
    },
    async delete(path) {
      deleted.push(path);
      if (path === planned[0]) {
        throw Object.assign(new Error('file was already removed'), missing);
      }
      if (path === planned[1]) {
        throw failure;
      }
      return localFileIO.delete(path);
    },
  };

  await assert.rejects(
    purgeMetastoreTable(
      localFileIO,
      table.metadataLocation,
      {
        purge: true,
        signal: controller.signal,
        fileIO: purgeIO,
        encryption: {},
        validateFiles(files) {
          planned = [...files];
          assert.ok(Object.isFrozen(files));
        },
      },
      (references) => {
        assert.equal(typeof references, 'function');
        assert.equal(references().checkLocal, true);
        return false;
      },
      {
        warehouse: directory,
        reservedLocations: [],
        assertNoReservedLocationOverlap() {},
        finish() {
          assert.fail('finish must not run after an incomplete purge');
        },
      },
    ),
    (error) => {
      assert.equal(error.icebergCode, 'PURGE_INCOMPLETE');
      assert.equal(error.metadataLocation, table.metadataLocation);
      assert.deepEqual(error.pendingFiles, planned.slice(1, 2));
      assert.deepEqual(error.errors, [failure]);
      return true;
    },
  );

  assert.ok(planned.length > 2);
  assert.deepEqual(bulkCalls, [{ files: planned, signal: controller.signal }]);
  assert.deepEqual(deleted, planned);
});

test('purges files individually when bulk deletion is unavailable', async (t) => {
  const { directory, table } = await localTable(t);
  const deleted = [];
  const planned = [];
  let finished;
  const io = {
    ...localFileIO,
    deleteFiles: undefined,
    async delete(path) {
      deleted.push(path);
      return localFileIO.delete(path);
    },
  };

  assert.equal(
    await purgeMetastoreTable(
      io,
      table.metadataLocation,
      {
        purge: true,
        encryption: {},
        validateFiles(files) {
          planned.push(...files);
        },
      },
      () => false,
      {
        warehouse: directory,
        assertNoReservedLocationOverlap() {},
        finish(filesRemoved) {
          finished = filesRemoved;
        },
      },
    ),
    true,
  );

  assert.ok(planned.length > 1);
  assert.deepEqual(deleted, planned);
  assert.equal(finished, true);
});

test('uses bulk deletion when the storage adapter supports it', async (t) => {
  const { directory, table } = await localTable(t);
  const calls = [];
  const planned = [];
  let finished;
  const io = {
    ...localFileIO,
    async deleteFiles(files) {
      calls.push([...files]);
    },
  };

  assert.equal(
    await purgeMetastoreTable(
      localFileIO,
      table.metadataLocation,
      {
        purge: true,
        fileIO: io,
        validateFiles(files) {
          planned.push(...files);
        },
      },
      () => false,
      {
        warehouse: directory,
        finish(filesRemoved) {
          finished = filesRemoved;
        },
      },
    ),
    true,
  );

  assert.ok(planned.length > 1);
  assert.deepEqual(calls, [planned]);
  assert.equal(finished, true);
});

test('keeps shared files and skips planning when file garbage collection is off',
  async (t) => {
    const { directory, table } = await localTable(t);
    let finish;
    let deleted = false;
    const purgeIO = {
      ...localFileIO,
      async deleteFiles() {
        deleted = true;
      },
    };

    assert.equal(
      await purgeMetastoreTable(
        localFileIO,
        table.metadataLocation,
        { purge: true, fileIO: purgeIO, validateFiles: () => {} },
        (references) => {
          assert.equal(typeof references, 'function');
          assert.ok(references().locations.length > 0);
          return true;
        },
        {
          warehouse: directory,
          reservedLocations: [],
          finish(filesRemoved) {
            finish = filesRemoved;
          },
        },
      ),
      true,
    );
    assert.equal(finish, false);
    assert.equal(deleted, false);

    const disabled = await LocalTable.create(
      join(directory, 'no-gc'),
      schema,
      { properties: { 'gc.enabled': 'false' } },
    );
    let references;
    let filesRemoved;
    assert.equal(
      await purgeMetastoreTable(
        localFileIO,
        disabled.metadataLocation,
        true,
        (value) => {
          references = value;
          return false;
        },
        {
          warehouse: directory,
          finish(value) {
            filesRemoved = value;
          },
        },
      ),
      true,
    );
    assert.equal(references, undefined);
    assert.equal(filesRemoved, false);
  });
