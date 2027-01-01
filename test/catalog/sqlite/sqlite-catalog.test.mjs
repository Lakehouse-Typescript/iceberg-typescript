import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import {
  mkdtemp,
  readFile,
  readdir,
  rm,
  stat,
  utimes,
  writeFile,
} from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { test } from 'node:test';
import { setImmediate } from 'node:timers/promises';
import { fileURLToPath, pathToFileURL } from 'node:url';
import {
  CommitConflictError,
  LocalTable,
} from '../../../dist/entrypoints/table.js';
import { SQLiteCatalog } from '../../../dist/entrypoints/sql.js';
import { stringifyIcebergJson } from '../../../dist/index.js';
import { bufferedLocalFileIO } from '../../../dist/io/local/file-io.js';
import { metastoreLocation } from '../../../dist/catalog/sql/locations/base.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'long', required: true }],
};
const rows = (table) =>
  Array.fromAsync(table.scan()).then((records) =>
    records.map((row) => row.id).sort(),
  );

async function workspace(t) {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-sqlite-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  return {
    database: join(root, 'catalog.db'),
    warehouse: join(root, 'warehouse'),
    metadata: join(root, 'warehouse', 'custom-metadata'),
  };
}

test('unregister keeps the table storage path reserved until it is reused',
  async (t) => {
    const { database, warehouse } = await workspace(t);
    const catalog = await SQLiteCatalog.open(database, { warehouse });
    t.after(() => catalog.close());
    await catalog.createNamespace(['events']);

    const id = { namespace: ['events'], name: 'records' };
    const otherId = { namespace: ['events'], name: 'other' };
    const table = await catalog.createTable(id, schema);
    const removed = await catalog.unregisterTable(id);

    assert.equal(removed.metadata.location, table.metadata.location);
    assert.equal(
      (await catalog.loadStagedTableMetadata(id)).location,
      table.metadata.location,
    );
    assert.throws(
      () => catalog.reserveTableLocation(otherId, table.metadata),
      (error) => error.icebergCode === 'CATALOG_ALREADY_EXISTS',
    );
    const unrelated = new URL(
      'unrelated.metadata.json',
      table.metadataLocation.startsWith('file:')
        ? table.metadataLocation : pathToFileURL(table.metadataLocation),
    );
    await writeFile(unrelated, stringifyIcebergJson({
      ...table.metadata,
      'table-uuid': randomUUID(),
    }));
    await assert.rejects(
      catalog.registerTable(otherId, unrelated),
      { icebergCode: 'INVALID_ARGUMENT' },
    );
    assert.equal(
      (await catalog.loadStagedTableMetadata(id))['table-uuid'],
      table.metadata['table-uuid'],
    );

    await catalog.releaseTableLocationReservation(id, table.metadata.location);
    await catalog.reserveTableLocation(otherId, table.metadata);
  });

test('recovers listed v1 partition specs before writes', async (t) => {
  const { database, warehouse } = await workspace(t);
  const catalog = await SQLiteCatalog.open(database, { warehouse });
  t.after(() => catalog.close());
  const identifier = { namespace: ['events'], name: 'legacy' };
  await catalog.createNamespace(identifier.namespace);
  let table = await catalog.createTable(identifier, schema, {
    formatVersion: 1,
  });
  table = await table.append([{ id: 1n }]);
  const bucket = { 'source-id': 1, name: 'id_bucket', transform: 'bucket[8]' };
  table = await table.updatePartitionSpec([bucket]);
  table = await table.append([{ id: 2n }]);
  const legacy = structuredClone(table.metadata);
  delete legacy['partition-specs'];
  delete legacy['default-spec-id'];
  delete legacy['last-partition-id'];
  const path = new URL(table.metadataLocation);
  await writeFile(path, stringifyIcebergJson(legacy));

  const opened = await catalog.loadTable(identifier);
  assert.equal(opened.metadata['partition-specs'], undefined);
  assert.deepEqual(await rows(opened), [1n, 2n]);
  const appended = await opened.append([{ id: 3n }]);
  assert.equal(appended.metadata['default-spec-id'], 1);
  const reopened = await catalog.loadTable(identifier);
  assert.deepEqual(await rows(reopened), [1n, 2n, 3n]);
  const rebased = await opened.append([{ id: 4n }], { retries: 1 });
  assert.deepEqual(await rows(rebased), [1n, 2n, 3n, 4n]);
});

test('assigns a v1 spec ID before writing to a layout with no retained files',
  async (t) => {
    const { database, warehouse } = await workspace(t);
    const catalog = await SQLiteCatalog.open(database, { warehouse });
    t.after(() => catalog.close());
    const identifier = { namespace: ['events'], name: 'legacy' };
    await catalog.createNamespace(identifier.namespace);
    let table = await catalog.createTable(identifier, schema, {
      formatVersion: 1,
    });
    table = await table.append([{ id: 1n }]);
    table = await table.updatePartitionSpec([
      { 'source-id': 1, name: 'id_bucket', transform: 'bucket[8]' },
    ]);
    const legacy = structuredClone(table.metadata);
    delete legacy['partition-specs'];
    delete legacy['default-spec-id'];
    delete legacy['last-partition-id'];
    await writeFile(
      new URL(table.metadataLocation), stringifyIcebergJson(legacy),
    );
    const opened = await catalog.loadTable(identifier);
    assert.deepEqual(await rows(opened), [1n]);
    const appended = await opened.append([{ id: 2n }]);
    const current = await catalog.loadTable(identifier);
    assert.equal(current.metadataLocation, appended.metadataLocation);
    assert.equal(current.metadata['default-spec-id'], 1);
    assert.deepEqual(current.metadata['partition-specs'].map(
      (spec) => spec['spec-id'],
    ), [0, 1]);
    assert.deepEqual(await rows(current), [1n, 2n]);
  },
);

test(
  'SQLite validates stored namespace properties before returning them as strings',
  async (t) => {
    const { database, warehouse } = await workspace(t);
    const catalog = await SQLiteCatalog.open(database, {
      warehouse,
      name: 'test-catalog',
    });
    t.after(() => catalog.close());
    await catalog.createNamespace(['events']);
    const db = new DatabaseSync(database);
    try {
      db.prepare(
        'INSERT INTO iceberg_namespace_properties (catalog_name, ' +
          'namespace, property_key, property_value) VALUES (?, ?, ?, ?)',
      ).run(
        'test-catalog',
        'events',
        'owner',
        Buffer.from('invalid binary value'),
      );
    } finally {
      db.close();
    }

    await assert.rejects(
      catalog.loadNamespace(['events']),
      /Expected string for property value/,
    );
  },
);

test(
  'SQLite catalogs atomically publish metadata and reuse table transactions and append retries',
  async (t) => {
    const { database, warehouse, metadata } = await workspace(t);
    const first = await SQLiteCatalog.open(database, {
      warehouse,
      strictNamespaces: true,
    });
    const second = await SQLiteCatalog.open(pathToFileURL(database), {
      warehouse,
    });
    t.after(() => {
      first.close();
      second.close();
    });
    const namespace = ['team_%', 'events'];
    const id = { namespace, name: 'rows' };
    await assert.rejects(
      first.createTable(id, schema),
      /No such SQLite catalog namespace/,
    );
    await first.createNamespace(namespace, { owner: 'engine' });
    assert.deepEqual(await second.listNamespaces(), [['team_%']]);
    assert.deepEqual(await second.listNamespaces(['team_%']), [namespace]);
    assert.equal((await second.loadNamespace(namespace)).owner, 'engine');
    assert.equal(second.namespaceExists(['team_x']), false);
    await assert.rejects(
      second.dropNamespace(['team_%']),
      /namespace is not empty/,
    );
    assert.deepEqual(
      await second.updateNamespaceProperties(namespace, {
        updates: { region: 'east' },
        removals: ['owner', 'missing'],
      }),
      { updated: ['region'], removed: ['owner'], missing: ['missing'] },
    );

    const created = await first.createTable(id, schema, {
      formatVersion: 3,
      properties: {
        'write.metadata.path': pathToFileURL(metadata).href,
        'write.metadata.compression-codec': 'gzip',
      },
    });
    const snapshot = await second.loadTable(id);
    assert.match(
      created.metadataLocation,
      /\/00000-[^/]+\.gz\.metadata\.json$/,
    );
    assert.equal(created.metadataLocation, snapshot.metadataLocation);
    assert.deepEqual(await first.listTables(namespace), [id]);
    assert.deepEqual(
      await Array.fromAsync(first.iterateTables(namespace)),
      [id],
    );

    const [a, b] = await Promise.all([
      created.append([{ id: 1n }], { format: 'avro' }),
      snapshot.append([{ id: 2n }], { format: 'parquet' }),
    ]);
    const head = await first.loadTable(id);
    const stale = a.metadataVersion < b.metadataVersion ? a : b;
    assert.equal(head.metadataVersion, 2);
    assert.deepEqual(await rows(head), [1n, 2n]);
    assert.ok(
      head.metadata.snapshots.every((item) =>
        item['manifest-list'].startsWith(pathToFileURL(metadata).href + '/'),
      ),
    );

    const listing = await readdir(metadata);
    await assert.rejects(
      stale.updateProperties({ marker: 'stale' }),
      CommitConflictError,
    );
    assert.deepEqual(await readdir(metadata), listing);
    const changed = await head.transaction(async (txn) => {
      await txn.table.updateProperties({ committed: 'yes' });
      await txn.table.append([{ id: 3n }], { format: 'avro' });
    });
    assert.equal(changed.metadataVersion, 3);
    assert.equal(changed.metadata.properties.committed, 'yes');
    assert.deepEqual(await rows(changed), [1n, 2n, 3n]);

    const db = new DatabaseSync(database);
    try {
      const pointer = db
        .prepare(
          'SELECT metadata_location, previous_metadata_location FROM ' +
            'iceberg_tables',
        )
        .get();
      assert.equal(pointer.metadata_location, changed.metadataLocation);
      assert.equal(pointer.previous_metadata_location, head.metadataLocation);
    } finally {
      db.close();
    }

    await assert.rejects(
      first.dropNamespace(namespace),
      /namespace is not empty/,
    );
    const renamed = { namespace, name: 'archive' };
    first.renameTable(id, renamed);
    assert.equal(await second.tableExists(id), false);
    assert.deepEqual(await rows(await second.loadTable(renamed)), [1n, 2n, 3n]);
    assert.equal(await first.dropTable(renamed), true);
    assert.equal(await first.dropTable(renamed), false);
    assert.ok((await stat(fileURLToPath(changed.metadataLocation))).isFile());
    assert.equal(await first.dropNamespace(namespace), true);
  },
);

test('SQLite namespace listings include prefixes, saved locations, and pages',
  async (t) => {
    const { database, warehouse } = await workspace(t);
    const catalog = await SQLiteCatalog.open(database, { warehouse });
    t.after(() => catalog.close());
    const alphaLocation = join(warehouse, 'custom-alpha');
    const betaLocation = join(warehouse, 'custom-beta');
    await catalog.createNamespace(['alpha'], { location: alphaLocation });
    await catalog.createNamespace(['alpha', 'child'], { owner: 'engine' });
    await catalog.createNamespace(
      ['beta', 'child'], { location: betaLocation },
    );

    assert.deepEqual(catalog.listNamespaceLocations(), [
      { namespace: ['alpha'], location: alphaLocation },
      {
        namespace: ['alpha', 'child'],
        location: metastoreLocation(warehouse, 'alpha', 'child'),
      },
      {
        namespace: ['beta'],
        location: metastoreLocation(warehouse, 'beta'),
      },
      { namespace: ['beta', 'child'], location: betaLocation },
    ]);
    assert.deepEqual(catalog.listNamespaceLocations({ limit: 1 }), [
      { namespace: ['alpha'], location: alphaLocation },
    ]);
    assert.deepEqual(catalog.listNamespaceLocationProperties({ limit: 1 }), [
      { namespace: ['alpha'], location: alphaLocation },
    ]);
    assert.deepEqual(
      await Array.fromAsync(catalog.iterateNamespaces([], { pageSize: 1 })),
      [['alpha'], ['beta']],
    );
    assert.throws(
      () => catalog.listNamespaceLocations({
        signal: AbortSignal.abort(),
      }),
      { name: 'AbortError' },
    );
    assert.throws(
      () => catalog.listNamespaceLocationProperties({
        signal: AbortSignal.abort(),
      }),
      { name: 'AbortError' },
    );
    await assert.rejects(
      catalog.listNamespaces(['missing']),
      { icebergCode: 'CATALOG_NOT_FOUND' },
    );
  });

test(
  'SQLite publishes and reopens draft v4 snapshots after a format upgrade',
  async (t) => {
    const { database, warehouse } = await workspace(t);
    const catalog = await SQLiteCatalog.open(database, { warehouse });
    t.after(() => catalog.close());
    const id = { namespace: ['events'], name: 'v4' };
    await catalog.createNamespace(id.namespace);
    let table = await catalog.createTable(id, schema, { formatVersion: 3 });
    table = await table.append([{ id: 1n }]);
    const snapshot = table.metadata['current-snapshot-id'];
    table = await table.upgrade(4);
    table = await table.append([{ id: 2n }]);
    const loaded = await catalog.loadTable(id);
    assert.equal(loaded.metadataLocation, table.metadataLocation);
    assert.match(
      loaded.metadata.snapshots.at(-1)['root-manifest'],
      /\.parquet$/,
    );
    assert.deepEqual(await rows(loaded), [1n, 2n]);
    assert.deepEqual(
      await Array.fromAsync(loaded.scan({ snapshotId: snapshot })),
      [{ id: 1n }],
    );
  },
);

test(
  'SQLite loads replaced metadata and respects custom readers after repeated opens',
  async (t) => {
    const { database, warehouse } = await workspace(t);
    const catalog = await SQLiteCatalog.open(database, {
      warehouse,
      fileIO: bufferedLocalFileIO,
    });
    t.after(() => catalog.close());
    const id = { namespace: ['events'], name: 'rows' };
    await catalog.createNamespace(id.namespace);
    const written = await (
      await catalog.createTable(id, schema)
    ).append([{ id: 1n }]);
    const original = await catalog.loadTable(id);
    const warm = await catalog.loadTable(id);
    structuredClone(warm.schema).fields[0].name = 'mutated';
    assert.deepEqual(await Array.fromAsync(warm.scan()), [{ id: 1n }]);

    const path = fileURLToPath(written.metadataLocation);
    const bytes = await readFile(path);
    const replaced = bytes
      .toString('utf8')
      .replace(/("name"\s*:\s*)"id"/g, '$1"ix"');
    assert.notEqual(replaced, bytes.toString('utf8'));
    assert.equal(Buffer.byteLength(replaced), bytes.byteLength);
    const { atime, mtime } = await stat(path);
    await writeFile(path, replaced);
    await utimes(path, atime, mtime);
    const replacement = await warm.refresh();
    assert.deepEqual(await Array.fromAsync(replacement.scan()), [{ ix: 1n }]);
    assert.deepEqual(await Array.fromAsync(original.scan()), [{ id: 1n }]);

    const large = structuredClone(replacement.metadata);
    large.properties = { ...large.properties, payload: 'x'.repeat(140 * 1024) };
    await writeFile(path, stringifyIcebergJson(large));
    assert.equal(
      (await catalog.loadTable(id)).metadata.properties.payload.length,
      140 * 1024,
    );
    assert.equal(
      (await catalog.loadTable(id)).metadata.properties.payload.length,
      140 * 1024,
    );
    await writeFile(path, replaced);
    assert.equal(
      (await catalog.loadTable(id)).metadata.properties?.payload,
      undefined,
    );

    let reads = 0;
    const fileIO = {
      ...bufferedLocalFileIO,
      async read(location) {
        assert.equal(this, fileIO);
        if (location === written.metadataLocation) {
          reads++;
          return bytes;
        }
        return bufferedLocalFileIO.read(location);
      },
    };
    const custom = await SQLiteCatalog.open(database, { warehouse, fileIO });
    t.after(() => custom.close());
    assert.equal((await custom.loadTable(id)).schema.fields[0].name, 'id');
    assert.equal(reads, 1);

    const current = await catalog.loadTable(id);
    await current.append([{ ix: 2n }]);
    const published = await catalog.loadTable(id);
    const result = await Array.fromAsync(published.scan());
    assert.deepEqual(result.map((row) => row.ix).sort(), [1n, 2n]);
  },
);

test(
  'SQLite waits for pending snapshot writes before cleaning up a failed metadata stage',
  { timeout: 5000 },
  async (t) => {
    const { database, warehouse } = await workspace(t);
    const catalog = await SQLiteCatalog.open(database, {
      warehouse,
      fileIO: bufferedLocalFileIO,
    });
    t.after(() => catalog.close());
    const id = { namespace: ['events'], name: 'rows' };
    await catalog.createNamespace(id.namespace);
    const table = await catalog.createTable(id, schema);
    const originalFiles = await readdir(warehouse, { recursive: true });
    const write = bufferedLocalFileIO.write;
    const manifestStarted = Promise.withResolvers();
    const metadataFailed = Promise.withResolvers();
    const finishManifest = Promise.withResolvers();
    const failure = new Error('Could not stage metadata');
    t.mock.method(bufferedLocalFileIO, 'write', async (path, bytes, signal) => {
      if (path.endsWith('.metadata.json')) {
        metadataFailed.resolve();
        throw failure;
      }
      if (path.endsWith('.avro')) {
        manifestStarted.resolve();
        await finishManifest.promise;
      }
      return write(path, bytes, signal);
    });

    let settled = false;
    const rejection = assert
      .rejects(table.append([{ id: 1n }]), failure)
      .finally(() => {
        settled = true;
      });
    try {
      await Promise.all([manifestStarted.promise, metadataFailed.promise]);
      await setImmediate();
      assert.equal(settled, false);
      assert.equal(
        (await catalog.loadTable(id)).metadataLocation,
        table.metadataLocation,
      );
    } finally {
      finishManifest.resolve();
      await rejection;
    }
    const paths = await readdir(warehouse, { recursive: true });
    assert.deepEqual(
      paths.filter((path) => /\.(parquet|avro|json)$/.test(path)),
      originalFiles.filter((path) => /\.(parquet|avro|json)$/.test(path)),
    );
  },
);

test(
  'SQLite can register existing metadata and read Java schema v0 and v1 databases',
  async (t) => {
    const { database, warehouse } = await workspace(t);
    const db = new DatabaseSync(database);
    t.after(() => db.close());
    db.exec(
      'CREATE TABLE iceberg_tables (catalog_name TEXT NOT NULL, ' +
        'table_namespace TEXT NOT NULL, table_name TEXT NOT NULL, ' +
        ('metadata_location TEXT, previous_metadata_location TEXT, ' +
          'PRIMARY KEY (catalog_name, table_namespace, table_name))'),
    );
    const catalog = await SQLiteCatalog.open(database, { warehouse });
    t.after(() => catalog.close());
    const imported = await (
      await LocalTable.create(join(warehouse, 'imports', 'events'), schema, {
        formatVersion: 1,
      })
    ).append([{ id: 1n }], { format: 'avro' });
    const id = { namespace: ['imports'], name: 'events' };
    const registered = await catalog.registerTable(
      id,
      imported.metadataLocation,
    );
    assert.equal(registered.metadataVersion, -1);
    assert.deepEqual(await rows(registered), [1n]);
    const changed = await registered.append([{ id: 2n }], { format: 'avro' });
    assert.equal(changed.metadataVersion, 0);
    assert.deepEqual(await rows(changed), [1n, 2n]);
    assert.equal(
      db
        .prepare('PRAGMA table_info(iceberg_tables)')
        .all()
        .some((row) => row.name === 'iceberg_type'),
      false,
    );
    const peer = await SQLiteCatalog.open(database, { warehouse });
    t.after(() => peer.close());
    await assert.rejects(
      peer.listViews(id.namespace),
      /require JDBC schema v1/,
    );
    assert.equal(
      db
        .prepare('PRAGMA table_info(iceberg_tables)')
        .all()
        .some((row) => row.name === 'iceberg_type'),
      false,
    );
    assert.equal(catalog.upgradeSchema(), true);
    assert.equal(catalog.upgradeSchema(), false);
    assert.deepEqual(await peer.listViews(id.namespace), []);
    const report = { ...id, name: 'report' };
    await peer.createView(report, {
      schema,
      representations: [
        { type: 'sql', dialect: 'spark', sql: 'SELECT id FROM events' },
      ],
    });
    assert.deepEqual(await catalog.listViews(id.namespace), [report]);
    assert.deepEqual(await catalog.listTables(id.namespace), [id]);
    assert.equal(await catalog.tableExists({ ...id, name: 'report' }), false);
    assert.equal(await catalog.dropTable({ ...id, name: 'report' }), false);
    await assert.rejects(
      catalog.createTable({ ...id, name: 'report' }, schema),
      { icebergCode: 'CATALOG_ALREADY_EXISTS' },
    );
    const modern = { ...id, name: 'new_events' };
    await peer.createTable(modern, schema);
    assert.equal(
      db
        .prepare('SELECT iceberg_type FROM iceberg_tables WHERE table_name = ?')
        .get(modern.name).iceberg_type,
      'TABLE',
    );
    const appended = await changed.append([{ id: 3n }], { format: 'avro' });
    assert.deepEqual(await rows(appended), [1n, 2n, 3n]);
    await assert.rejects(
      catalog.createNamespace(['one.two']),
      /cannot contain dots/,
    );
    await assert.rejects(
      catalog.createNamespace(['..']),
      /Invalid SQLite catalog identifier/,
    );
  },
);

test('SQLite checks same-namespace rename preconditions', async (t) => {
  const { database, warehouse } = await workspace(t);
  const catalog = await SQLiteCatalog.open(database, { warehouse });
  t.after(() => catalog.close());
  const id = { namespace: ['events'], name: 'records' };
  const next = { ...id, name: 'renamed' };
  await catalog.createNamespace(id.namespace);
  const table = await catalog.createTable(id, schema);
  await assert.rejects(catalog.renameTable(id, next, {
    expectedMetadataLocation: 'stale',
  }), CommitConflictError);
  await catalog.renameTable(id, next, {
    expectedMetadataLocation: table.metadataLocation,
  });
  assert.deepEqual(await catalog.listTables(id.namespace), [next]);
});
