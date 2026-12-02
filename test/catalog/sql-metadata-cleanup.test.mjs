import assert from 'node:assert/strict';
import { link, mkdtemp, rm, symlink } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';
import {
  PostgreSQLCatalog,
  SQLiteCatalog,
} from '../../dist/entrypoints/sql.js';
import {
  connectionString, fixture as postgresFixture, schema,
} from './postgres-catalog-fixture.mjs';

const id = { namespace: ['cleanup'], name: 'table' };
const alias = { ...id, name: 'alias' };
const warehouse = 's3://warehouse';
const canonical = (path) => path.replace(/^s3a:/, 's3:');

function storage() {
  const objects = new Map();
  let nextVersion = 0;
  let stalledDelete;
  const io = {
    async read(path) {
      const object = objects.get(canonical(path));
      if (!object) {
        throw Object.assign(new Error('Object missing'), { code: 'ENOENT' });
      }
      return object.bytes;
    },
    async write(path, bytes) {
      const key = canonical(path);
      assert.ok(!objects.has(key));
      objects.set(key, { bytes, version: String(++nextVersion) });
    },
    async delete(path) {
      objects.delete(canonical(path));
    },
    async *listFiles(directory) {
      for (const [path, { version }] of objects) {
        if (path.startsWith(canonical(directory) + '/')) {
          yield { path, lastModifiedMs: 1, version };
        }
      }
    },
    async deleteFileIfUnchanged(file) {
      const gate = stalledDelete;
      if (gate) {
        stalledDelete = undefined;
        gate.started.resolve(file);
        await gate.resume.promise;
      }
      const path = canonical(file.path);
      const removed = objects.get(path)?.version === file.version &&
        objects.delete(path);
      if (gate && removed) {
        throw new Error('Delete response lost');
      }
      return removed;
    },
  };
  return {
    io,
    objects,
    stall() {
      return stalledDelete = {
        started: Promise.withResolvers(),
        resume: Promise.withResolvers(),
      };
    },
  };
}

async function catalogs(adapter, t) {
  const undoDelay = 'UPDATE iceberg_metadata_cleanup SET retry_after = 0';
  if (adapter === 'postgres') {
    const { db } = await postgresFixture(t);
    return {
      open: (config) => PostgreSQLCatalog.open(db, config),
      retryNow: () => db.query(undoDelay),
    };
  }
  const root = await mkdtemp(join(tmpdir(), 'iceberg-cleanup-'));
  const path = join(root, 'catalog.db');
  const opened = [];
  t.after(async () => {
    for (const catalog of opened) {
      catalog.close();
    }
    await rm(root, { recursive: true, force: true });
  });
  return {
    async open(config) {
      const catalog = await SQLiteCatalog.open(path, {
        ...config, busyTimeoutMs: 0,
      });
      opened.push(catalog);
      return catalog;
    },
    retryNow() {
      const database = new DatabaseSync(path);
      try {
        database.exec(undoDelay);
      } finally {
        database.close();
      }
    },
  };
}

for (const adapter of ['sqlite', 'postgres']) {
  test(
    adapter + ' protects live S3 aliases during snapshot expiration',
    { skip: adapter === 'postgres' && !connectionString },
    async (t) => {
      const { open } = await catalogs(adapter, t);
      const { io, objects } = storage();
      const catalog = await open({ warehouse, fileIO: io });
      let table = await catalog.createTable(id, schema);
      table = await table.append([{ id: 1 }]);
      const [original] = await table.planFiles();
      const originalPath = original.file.path;
      table = await table.append([{ id: 2 }]);
      const retired = (await table.planFiles()).find(
        ({ file }) => file.path !== originalPath,
      ).file.path;
      table = await table.replacePartitions([{ id: 3 }]);
      const aliasedPath = originalPath.replace('s3://', 's3a://');
      const aliased = await table.describeDataFile(aliasedPath);
      table = await table.appendFiles([aliased]);

      table = await table.expireSnapshots({
        olderThan: Date.now() + 1_000,
        cleanupLevel: 'all',
      });

      assert.ok(objects.has(originalPath));
      assert.ok(!objects.has(retired));
      assert.deepEqual(
        (await Array.fromAsync(table.scan())).map(({ id }) => id).sort(),
        [1n, 3n],
      );
    },
  );

  test(
    adapter + ' rejects a second table registered at the same location',
    { skip: adapter === 'postgres' && !connectionString },
    async (t) => {
      const { open } = await catalogs(adapter, t);
      const { io, objects } = storage();
      const catalog = await open({ warehouse, fileIO: io });
      const table = await (await catalog.createTable(id, schema))
        .append([{ id: 1 }]);
      await assert.rejects(
        catalog.registerTable(
          alias,
          table.metadataLocation.replace('s3://', 's3a://'),
        ),
        { icebergCode: 'INVALID_ARGUMENT' },
      );
      assert.equal(await catalog.dropTable(id, { purge: true }), true);
      assert.equal(objects.size, 0);
    },
  );

  test(
    adapter + ' rejects local metadata aliases during registration',
    { skip: adapter === 'postgres' && !connectionString },
    async (t) => {
      const { open } = await catalogs(adapter, t);
      const root = await mkdtemp(join(tmpdir(), 'iceberg-purge-alias-'));
      t.after(() => rm(root, { recursive: true, force: true }));
      const catalog = await open({ warehouse: root });

      for (const kind of ['absolute', 'symlink', 'hardlink']) {
        const source = { ...id, name: kind };
        const peer = { ...alias, name: kind + '_peer' };
        const table = await (await catalog.createTable(source, schema))
          .append([{ id: 1 }]);
        const path = fileURLToPath(table.metadataLocation);
        const pointer = kind === 'absolute'
          ? path
          : join(root, kind + '.metadata.json');
        if (kind === 'symlink') {
          await symlink(path, pointer);
        }
        if (kind === 'hardlink') {
          await link(path, pointer);
        }
        await assert.rejects(
          catalog.registerTable(peer, pointer),
          { icebergCode: 'INVALID_ARGUMENT' },
        );
        assert.equal(await catalog.dropTable(source, { purge: true }), true);
        assert.equal(await catalog.tableOrViewExists(peer), false);
      }
    },
  );

  test(
    adapter + ' retains cleanup claims across lost delete responses',
    { skip: adapter === 'postgres' && !connectionString, timeout: 10000 },
    async (t) => {
      const { open, retryNow } = await catalogs(adapter, t);
      const store = storage();
      const options = { warehouse, fileIO: store.io };
      const catalog = await open({
        ...options, remoteMetadataCleanup: 'managed',
      });
      const peer = await open({ ...options, name: 'peer' });
      const initial = await catalog.createTable(id, schema, {
        properties: {
          'write.metadata.delete-after-commit.enabled': 'true',
          'write.metadata.previous-versions-max': '1',
        },
      });
      const first = await initial.updateProperties({ step: 'first' });
      await catalog.transaction([id], async (tx) =>
        tx.table(id).updateProperties({ step: 'second' }),
      );
      const path = initial.metadataLocation;
      const original = store.objects.get(path);
      assert.ok(original);
      const gate = store.stall();
      const cleanup = catalog.runMetadataCleanup();
      try {
        const observed = await Promise.race([
          gate.started.promise,
          cleanup.then(() => assert.fail('Cleanup completed without a delete')),
        ]);
        assert.equal(observed.path, path);
        const unrelated = { ...id, name: 'concurrent' };
        await peer.createTable(unrelated, schema);
        await assert.rejects(
          peer.registerTable(alias, path.replace(/^s3:/, 's3a:')),
          { icebergCode: 'INVALID_ARGUMENT' },
        );
        await assert.rejects(
          peer.registerTable(alias, first.metadataLocation),
          { icebergCode: 'INVALID_ARGUMENT' },
        );
        assert.ok(store.objects.has(path));
      } finally {
        gate.resume.resolve();
      }
      const failed = await cleanup;
      assert.equal(failed.failures.length, 1);
      assert.equal(failed.failures[0].path, path);
      assert.equal(store.objects.has(path), false);

      await store.io.write(path, original.bytes);
      await retryNow();
      const reopened = await open({
        ...options, remoteMetadataCleanup: 'managed',
      });
      assert.deepEqual(await reopened.runMetadataCleanup(), {
        deleted: 0, skipped: 1, deferred: 0, failures: [],
      });
      assert.ok(store.objects.has(path));
      await assert.rejects(peer.registerTable(alias, path), {
        icebergCode: 'INVALID_ARGUMENT',
      });
      assert.deepEqual(await reopened.runMetadataCleanup(), {
        deleted: 0, skipped: 0, deferred: 0, failures: [],
      });

      const latest = await reopened.loadTable(id);
      await latest.updateProperties({ step: 'third' });
      assert.deepEqual(await reopened.runMetadataCleanup(), {
        deleted: 1, skipped: 0, deferred: 0, failures: [],
      });
      assert.equal(store.objects.has(first.metadataLocation), false);
    },
  );
}
