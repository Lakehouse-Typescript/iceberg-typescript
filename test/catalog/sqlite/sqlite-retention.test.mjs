import assert from 'node:assert/strict';
import { mkdir, mkdtemp, rm, stat, symlink, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { test } from 'node:test';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { applyTableCommit } from '../../../dist/entrypoints/rest.js';
import { LocalTable } from '../../../dist/entrypoints/table.js';
import { SQLiteCatalog } from '../../../dist/entrypoints/sql.js';
import { stringifyIcebergJson } from '../../../dist/index.js';

const namespace = ['history'];
const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'int', required: true }],
};
const enabled = 'write.metadata.delete-after-commit.enabled';
const limit = 'write.metadata.previous-versions-max';
const exists = async (location) =>
  stat(new URL(location)).then(
    () => true,
    (error) => {
      if (error.code === 'ENOENT') {
        return false;
      }
      throw error;
    },
  );

async function workspace(t) {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-sqlite-retention-'));
  const database = join(root, 'catalog.db');
  const warehouse = join(root, 'warehouse');
  const catalog = await SQLiteCatalog.open(database, { warehouse });
  catalog.createNamespace(namespace);
  t.after(async () => {
    catalog.close();
    await rm(root, { recursive: true, force: true });
  });
  return { root, database, warehouse, catalog };
}

test('SQLite cleans cloud metadata and rejects location aliases', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-sqlite-cloud-retention-'));
  const objects = new Map();
  const canonical = (path) => path.replace(/^s3a:\/\//, 's3://');
  let pendingDeletion;
  const io = {
    async read(path) {
      const object = objects.get(canonical(path));
      if (!object) {
        throw new Error('Missing object');
      }
      return object.bytes;
    },
    async write(path, bytes) {
      assert.ok(!objects.has(canonical(path)));
      objects.set(canonical(path), { bytes, version: '1' });
    },
    async delete(path) {
      throw new Error('Unexpected unconditional delete of ' + path);
    },
    async *listFiles(directory) {
      for (const [path, { version }] of objects) {
        if (path.startsWith(canonical(directory) + '/')) {
          yield { path, lastModifiedMs: 0, version };
        }
      }
    },
    async deleteFileIfUnchanged(file) {
      const path = canonical(file.path);
      if (path === pendingDeletion?.path) {
        pendingDeletion.started.resolve();
        await pendingDeletion.resume.promise;
      }
      return objects.get(path)?.version === file.version &&
        objects.delete(path);
    },
  };
  const database = join(root, 'catalog.db');
  const catalogs = [];
  t.after(async () => {
    for (const catalog of catalogs.reverse()) {
      catalog.close();
    }
    await rm(root, { recursive: true, force: true });
  });
  for (const [name, location, warehouse] of [
    ['s3', 's3a://warehouse/history/table', 's3://warehouse'],
    ['gcs', 'gs://warehouse/history/table', 'gs://warehouse'],
    [
      'azure',
      'abfss://warehouse@account.dfs.core.windows.net/history/table',
      'abfss://warehouse@account.dfs.core.windows.net',
    ],
  ]) {
    const catalog = await SQLiteCatalog.open(database, {
      warehouse, name, fileIO: io,
    });
    const aliasCatalog = await SQLiteCatalog.open(database, {
      warehouse, name: 'alias_' + name, fileIO: io,
    });
    catalogs.push(catalog, aliasCatalog);
    const id = { namespace, name };
    const initial = await catalog.createTable(id, schema, {
      location,
      properties: {
        [enabled]: 'true', [limit]: '1',
        'write.metadata.compression-codec': 'gzip',
      },
    });
    const first = await initial.updateProperties({ step: 'one' });
    if (name === 's3') {
      await assert.rejects(
        aliasCatalog.registerTable(id, canonical(initial.metadataLocation)),
        { icebergCode: 'INVALID_ARGUMENT' },
      );
    }
    if (name === 'gcs') {
      pendingDeletion = {
        path: initial.metadataLocation,
        started: Promise.withResolvers(),
        resume: Promise.withResolvers(),
      };
    }
    const commit = first.updateProperties({ step: 'two' });
    if (name === 'gcs') {
      await pendingDeletion.started.promise;
      const registration = assert.rejects(
        aliasCatalog.registerTable(id, initial.metadataLocation),
        /Missing object/,
      );
      pendingDeletion.resume.resolve();
      await registration;
    }
    const second = await commit;
    assert.equal(
      objects.has(canonical(initial.metadataLocation)), false,
    );
    assert.ok(objects.has(canonical(first.metadataLocation)));
    const third = await second.updateProperties({ step: 'three' });
    assert.ok(!objects.has(canonical(first.metadataLocation)));
    assert.equal(
      (await catalog.loadTable(id)).metadataLocation, third.metadataLocation,
    );
  }
});

test(
  'SQLite removes opted-in metadata that rolls out of history across codec and directory changes',
  async (t) => {
    const { warehouse, catalog } = await workspace(t);
    const id = { namespace, name: 'events' };
    const initial = await catalog.createTable(id, schema, {
      properties: { [limit]: '1' },
    });
    const first = await initial.updateProperties({
      'write.metadata.compression-codec': 'gzip',
    });
    const second = await first.updateProperties({
      [enabled]: 'true',
      'write.metadata.path': pathToFileURL(join(warehouse, 'custom')).href,
    });
    assert.equal(await exists(initial.metadataLocation), false);
    assert.equal(await exists(first.metadataLocation), true);
    assert.match(first.metadataLocation, /\.gz\.metadata\.json$/);
    assert.match(second.metadataLocation, /\/custom\//);
    const third = await second.updateProperties({
      'write.metadata.compression-codec': 'none',
    });
    assert.equal(await exists(first.metadataLocation), false);
    assert.equal(await exists(second.metadataLocation), true);
    assert.equal(await exists(third.metadataLocation), true);
    assert.deepEqual(
      (await catalog.loadTable(id)).metadata['metadata-log'].map(
        (entry) => entry['metadata-file'],
      ),
      [second.metadataLocation],
    );

    const disabled = { namespace, name: 'disabled' };
    const other = await catalog.createTable(disabled, schema, {
      properties: { [limit]: '1' },
    });
    await (
      await other.updateProperties({ step: 'first' })
    ).updateProperties({ step: 'second' });
    assert.equal(await exists(other.metadataLocation), true);
  },
);

test(
  'SQLite rejects table location aliases across catalog names',
  async (t) => {
    const { database, warehouse, catalog } = await workspace(t);
    const id = { namespace, name: 'main' };
    const first = await catalog.createTable(id, schema, {
      properties: { [enabled]: 'true', [limit]: '2' },
    });
    const second = await first.updateProperties({ step: 'one' });
    const third = await second.updateProperties({ step: 'two' });
    const other = await SQLiteCatalog.open(database, {
      warehouse,
      name: 'other',
    });
    t.after(() => other.close());
    const currentAlias = { namespace, name: 'current_alias' };
    const previousAlias = { namespace, name: 'previous_alias' };
    const linked = join(warehouse, 'alias metadata.json');
    await symlink(fileURLToPath(second.metadataLocation), linked);
    await assert.rejects(
      other.registerTable(currentAlias, fileURLToPath(first.metadataLocation)),
      { icebergCode: 'INVALID_ARGUMENT' },
    );
    await assert.rejects(
      other.registerTable(previousAlias, pathToFileURL(linked)),
      { icebergCode: 'INVALID_ARGUMENT' },
    );
    assert.equal(await exists(first.metadataLocation), true);
    assert.equal(await exists(second.metadataLocation), true);
    assert.equal(await exists(pathToFileURL(linked).href), true);
    assert.equal(
      (await catalog.loadTable(id)).metadataLocation,
      third.metadataLocation,
    );
  },
);

test(
  'SQLite batch metadata cleanup runs after commit and leaves old files on a failed second update',
  async (t) => {
    const { database, catalog } = await workspace(t);
    const ids = ['left', 'right'].map((name) => ({ namespace, name }));
    const base = await Promise.all(
      ids.map((id) =>
        catalog.createTable(id, schema, {
          properties: { [enabled]: 'true', [limit]: '1' },
        }),
      ),
    );
    const heads = await Promise.all(
      base.map((table) => table.updateProperties({ step: 'one' })),
    );
    const db = new DatabaseSync(database);
    t.after(() => db.close());
    db.exec(
      'CREATE TRIGGER fail_right BEFORE UPDATE OF metadata_location ON ' +
        'iceberg_tables ' +
        ("WHEN OLD.table_name = 'right' BEGIN SELECT RAISE(ABORT, 'right " +
          "failed'); END"),
    );
    const update = async (tx) => {
      for (const id of ids) {
        await tx.table(id).updateProperties({ step: 'two' });
      }
    };
    await assert.rejects(catalog.transaction(ids, update), /right failed/);
    for (const [index, id] of ids.entries()) {
      assert.equal(await exists(base[index].metadataLocation), true);
      assert.equal(
        (await catalog.loadTable(id)).metadataLocation,
        heads[index].metadataLocation,
      );
    }
    db.exec('DROP TRIGGER fail_right');
    const committed = await catalog.transaction(ids, update);
    for (const [index, table] of committed.entries()) {
      assert.equal(await exists(base[index].metadataLocation), false);
      assert.equal(await exists(heads[index].metadataLocation), true);
      assert.equal(await exists(table.metadataLocation), true);
    }
  },
);

test(
  'SQLite prunes imported numbered metadata while leaving history entries from another table intact',
  async (t) => {
    const { warehouse, catalog } = await workspace(t);
    const owned = await LocalTable.create(
      join(warehouse, ...namespace, 'imported'), schema, { formatVersion: 1 },
    );
    const foreign = await LocalTable.create(
      join(warehouse, 'foreign'),
      schema,
      {
        formatVersion: 1,
      },
    );
    const base = structuredClone(owned.metadata);
    base.properties = { ...base.properties, [enabled]: 'true', [limit]: '1' };
    base['metadata-log'] = [owned, foreign].map((table) => ({
      'metadata-file': table.metadataLocation,
      'timestamp-ms': table.metadata['last-updated-ms'],
    }));
    const path = join(warehouse, 'metadata', 'imported.metadata.json');
    await mkdir(join(warehouse, 'metadata'), { recursive: true });
    await writeFile(path, stringifyIcebergJson(base), { flag: 'wx' });
    const registered = await catalog.registerTable(
      { namespace, name: 'imported' },
      pathToFileURL(path),
    );
    const committed = await registered.updateProperties({ updated: 'yes' });
    assert.equal(await exists(owned.metadataLocation), false);
    assert.equal(await exists(foreign.metadataLocation), true);
    assert.equal(await exists(registered.metadataLocation), true);
    assert.equal(committed.metadata['format-version'], 1);
  },
);

test(
  'SQLite removes legacy v1 metadata without a UUID after upgrading the table',
  async (t) => {
    const { warehouse, catalog } = await workspace(t);
    const written = await LocalTable.create(
      join(warehouse, ...namespace, 'legacy'), schema, { formatVersion: 1 },
    );
    const metadata = structuredClone(written.metadata);
    delete metadata['table-uuid'];
    metadata.properties = {
      ...metadata.properties,
      [enabled]: 'true',
      [limit]: '1',
    };
    const location = pathToFileURL(
      join(warehouse, 'legacy.metadata.json'),
    ).href;
    await writeFile(new URL(location), stringifyIcebergJson(metadata), {
      flag: 'wx',
    });
    const table = await catalog.registerTable(
      { namespace, name: 'legacy' },
      location,
    );
    const upgraded = await table.upgrade(2);
    assert.ok(upgraded.metadata['table-uuid']);
    assert.equal(await exists(location), true);
    await upgraded.updateProperties({ marker: 'v2' });
    assert.equal(await exists(location), false);
    assert.equal(await exists(upgraded.metadataLocation), true);
  },
);

test('SQLite catalog commits can assign the first table UUID', async (t) => {
  const { warehouse, catalog } = await workspace(t);
  const written = await LocalTable.create(
    join(warehouse, ...namespace, 'legacy'), schema, { formatVersion: 1 },
  );
  const metadata = structuredClone(written.metadata);
  delete metadata['table-uuid'];
  const location = pathToFileURL(
    join(warehouse, 'legacy.metadata.json'),
  ).href;
  await writeFile(new URL(location), stringifyIcebergJson(metadata));
  const id = { namespace, name: 'legacy' };
  const table = await catalog.registerTable(id, location);
  const proposed = applyTableCommit(table.metadata, [], [
    { action: 'upgrade-format-version', 'format-version': 2 },
  ]);
  assert.ok(proposed['table-uuid']);

  const committed = await catalog.commitTableMetadata(id, location, proposed);
  const reopened = await catalog.loadTable(id);
  assert.equal(reopened.metadataLocation, committed.metadataLocation);
  assert.equal(reopened.metadata['format-version'], 2);
  assert.equal(reopened.metadata['table-uuid'], proposed['table-uuid']);

  await assert.rejects(catalog.commitTableMetadata(
    id, committed.metadataLocation, {
      ...proposed,
      'table-uuid': 'd2d6cb1c-67ae-4b17-a5a6-4b3a6be7a207',
    },
  ), { icebergCode: 'COMMIT_BASE_REPLACED' });
});
