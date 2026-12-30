import assert from 'node:assert/strict';
import { access, mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { DatabaseSync } from 'node:sqlite';
import { SQLiteCatalog } from '../../../dist/entrypoints/sql.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'long', required: true }],
};

async function openCatalog(t) {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-sqlite-deleted-'));
  const catalog = await SQLiteCatalog.open(join(root, 'catalog.db'), {
    warehouse: join(root, 'warehouse'),
  });
  t.after(async () => {
    catalog.close();
    await rm(root, { recursive: true, force: true });
  });
  await catalog.createNamespace(['events']);
  return { catalog, warehouse: join(root, 'warehouse') };
}

const expiredTimes = () => {
  const deletedAt = Date.now() - 2;
  return { deletedAt, expiresAt: deletedAt + 1 };
};

test('migrates deleted names so old records can coexist with new ones',
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), 'iceberg-deleted-migration-'));
    const database = join(root, 'catalog.db');
    const warehouse = join(root, 'warehouse');
    const legacy = new DatabaseSync(database);
    legacy.exec(
      'CREATE TABLE iceberg_catalog_deleted_tabulars (' +
        'deleted_id VARCHAR(36) NOT NULL PRIMARY KEY, ' +
        'catalog_name VARCHAR(255) NOT NULL, ' +
        'table_namespace VARCHAR(255) NOT NULL, ' +
        'table_name VARCHAR(255) NOT NULL, namespace_json TEXT NOT NULL, ' +
        'object_type VARCHAR(5) NOT NULL, metadata_location TEXT NOT NULL, ' +
        'deleted_at_ms BIGINT NOT NULL, expires_at_ms BIGINT NOT NULL, ' +
        'UNIQUE (catalog_name, table_namespace, table_name))',
    );
    const deletedAt = Date.now();
    legacy.prepare(
      'INSERT INTO iceberg_catalog_deleted_tabulars (' +
        'deleted_id, catalog_name, table_namespace, table_name, ' +
        'namespace_json, object_type, metadata_location, deleted_at_ms, ' +
        'expires_at_ms) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)',
    ).run(
      '00000000-0000-4000-8000-000000000001',
      'iceberg',
      'events',
      'records',
      '["events"]',
      'TABLE',
      'file:///warehouse/events/records/metadata/v1.metadata.json',
      deletedAt,
      deletedAt + 60_000,
    );
    legacy.close();

    const catalog = await SQLiteCatalog.open(database, { warehouse });
    t.after(async () => {
      catalog.close();
      await rm(root, { recursive: true, force: true });
    });
    const inserted = catalog.db.prepare(
      'INSERT INTO iceberg_catalog_deleted_tabulars (' +
        'deleted_id, catalog_name, table_namespace, table_name, ' +
        'namespace_json, object_type, metadata_location, deleted_at_ms, ' +
        'expires_at_ms) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)',
    ).run(
      '00000000-0000-4000-8000-000000000002',
      'iceberg',
      'events',
      'records',
      '["events"]',
      'TABLE',
      'file:///warehouse/events/records-replacement/metadata/v1.metadata.json',
      deletedAt + 1,
      deletedAt + 60_001,
    );
    assert.equal(inserted.changes, 1);
    const page = catalog.listDeletedTabularsPage({
      catalogName: 'iceberg', pageToken: '', pageSize: 10,
    });
    assert.deepEqual(
      page.values.map(({ id, identifier }) => [id, identifier.name]),
      [
        ['00000000-0000-4000-8000-000000000002', 'records'],
        ['00000000-0000-4000-8000-000000000001', 'records'],
      ].sort(([left], [right]) => left.localeCompare(right)),
    );
  },
);

test('pages deleted tables and views, then restores them and cancels purge tasks',
  async (t) => {
    const { catalog } = await openCatalog(t);
    const tableId = { namespace: ['events'], name: 'records' };
    const secondTableId = { namespace: ['events'], name: 'archive' };
    const viewId = { namespace: ['events'], name: 'summary' };
    const table = await catalog.createTable(tableId, schema);
    const secondTable = await catalog.createTable(secondTableId, schema);
    const view = await catalog.createView(viewId, {
      schema,
      representations: [{
        type: 'sql',
        dialect: 'spark',
        sql: 'SELECT id FROM events',
      }],
    });
    const expiresAt = Date.now() + 60_000;
    const deleted = [
      catalog.softDeleteTabular(
        tableId, 'table', expiresAt, Date.now(), table.metadata.location,
      ),
      catalog.softDeleteTabular(
        secondTableId,
        'table',
        expiresAt,
        Date.now(),
        secondTable.metadata.location,
      ),
      catalog.softDeleteTabular(
        viewId, 'view', expiresAt, Date.now(), view.metadata.location,
      ),
    ];
    assert.deepEqual(
      deleted.map((item) => item.type).sort(),
      ['table', 'table', 'view'],
    );
    assert.deepEqual(
      deleted.map((item) => item.location).sort(),
      [table.metadata.location, secondTable.metadata.location,
        view.metadata.location].sort(),
    );

    const firstPage = catalog.listDeletedTabularsPage({
      catalogName: 'iceberg', pageToken: '', pageSize: 2,
    });
    assert.equal(firstPage.values.length, 2);
    assert.ok(firstPage.values.every((item) =>
      typeof item.location === 'string'
    ));
    assert.ok(firstPage.nextPageToken);
    const secondPage = catalog.listDeletedTabularsPage({
      catalogName: 'iceberg',
      pageToken: firstPage.nextPageToken,
      pageSize: 2,
    });
    assert.equal(secondPage.values.length, 1);
    assert.equal(secondPage.nextPageToken, null);
    assert.equal(
      new Set([...firstPage.values, ...secondPage.values].map(({ id }) => id))
        .size,
      3,
    );
    assert.throws(
      () => catalog.listDeletedTabularsPage({
        catalogName: 'iceberg', pageToken: '', pageSize: 0,
      }),
      { icebergCode: 'INVALID_ARGUMENT' },
    );
    assert.throws(
      () => catalog.listDeletedTabularsPage({
        catalogName: 'iceberg', pageToken: 'bad', pageSize: 10,
      }),
      { icebergCode: 'INVALID_ARGUMENT' },
    );

    const tableDeletion = deleted.find((item) =>
      item.identifier.name === tableId.name
    );
    const viewDeletion = deleted.find((item) => item.type === 'view');
    assert.ok(tableDeletion);
    assert.ok(viewDeletion);
    assert.equal(await catalog.restoreDeletedTabular(tableDeletion.id), true);
    assert.equal(await catalog.restoreDeletedTabular(viewDeletion.id), true);
    assert.equal(catalog.tableOrViewExists(tableId), true);
    assert.equal(await catalog.viewExists(viewId), true);
    assert.equal(
      catalog.getLatestTaskByDedupeKey(
        'deleted-tabular-purge:' + tableDeletion.id,
      ).status,
      'cancelled',
    );
    assert.equal(
      catalog.getLatestTaskByDedupeKey(
        'deleted-tabular-purge:' + viewDeletion.id,
      ).status,
      'cancelled',
    );
    assert.equal(
      table.metadata.location,
      (await catalog.loadTable(tableId)).metadata.location,
    );
    assert.equal(
      view.metadata.location,
      (await catalog.loadView(viewId)).metadata.location,
    );
    assert.equal(await catalog.restoreDeletedTabular(tableDeletion.id), false);
  },
);

test('reuses soft-deleted table names while keeping recovery records',
  async (t) => {
    const { catalog, warehouse } = await openCatalog(t);
    const id = { namespace: ['events'], name: 'records' };
    const original = await (await catalog.createTable(id, schema))
      .append([{ id: 1n }]);
    const deletion = catalog.softDeleteTabular(
      id,
      'table',
      Date.now() + 60_000,
      Date.now(),
      original.metadata.location,
    );
    assert.ok(deletion);

    const replacement = await catalog.createTable(id, schema, {
      location: join(warehouse, 'events', 'records-replacement'),
    });
    assert.notEqual(
      replacement.metadata.location,
      original.metadata.location,
    );
    await assert.rejects(
      catalog.restoreDeletedTabular(deletion.id),
      { icebergCode: 'CATALOG_ALREADY_EXISTS' },
    );
    assert.equal(catalog.listDeletedTabularsPage({
      catalogName: 'iceberg', pageToken: '', pageSize: 10,
    }).values.some(({ id }) => id === deletion.id), true);

    const replacementDeletion = catalog.softDeleteTabular(
      id,
      'table',
      Date.now() + 60_000,
      Date.now(),
      replacement.metadata.location,
    );
    assert.ok(replacementDeletion);
    assert.equal(catalog.listDeletedTabularsPage({
      catalogName: 'iceberg', pageToken: '', pageSize: 10,
    }).values.filter((entry) =>
      entry.identifier.name === id.name
    ).length, 2);

    assert.equal(await catalog.restoreDeletedTabular(deletion.id), true);
    const restored = await catalog.loadTable(id);
    assert.equal(restored.metadata['table-uuid'],
      original.metadata['table-uuid']);
    assert.deepEqual(await Array.fromAsync(restored.scan()), [{ id: 1n }]);
    assert.deepEqual(
      catalog.listDeletedTabularsPage({
        catalogName: 'iceberg', pageToken: '', pageSize: 10,
      }).values.map(({ id }) => id),
      [replacementDeletion.id],
    );
  },
);

test('purges expired tables and views and retains roots when file GC is disabled',
  async (t) => {
    const { catalog } = await openCatalog(t);
    const id = { namespace: ['events'], name: 'records' };
    const table = await catalog.createTable(id, schema);
    const withData = await table.append([{ id: 1n }], { format: 'avro' });
    const manifestList = new URL(
      withData.metadata.snapshots.at(-1)['manifest-list'],
    );
    const tableTimes = expiredTimes();
    const tableDeletion = catalog.softDeleteTabular(
      id, 'table', tableTimes.expiresAt, tableTimes.deletedAt,
    );
    assert.ok(tableDeletion);

    const viewId = { namespace: ['events'], name: 'summary' };
    await catalog.createView(viewId, {
      schema,
      representations: [{
        type: 'sql', dialect: 'spark', sql: 'SELECT id FROM events',
      }],
    });
    const viewTimes = expiredTimes();
    const viewDeletion = catalog.softDeleteTabular(
      viewId, 'view', viewTimes.expiresAt, viewTimes.deletedAt,
    );
    assert.ok(viewDeletion);

    const now = Date.now();
    assert.deepEqual(await catalog.purgeExpiredDeletedTabulars(10, now), {
      purged: 2,
      failed: 0,
    });
    assert.equal(catalog.listDeletedTabularsPage({
      catalogName: 'iceberg', pageToken: '', pageSize: 10,
    }).values.length, 0);
    await assert.rejects(access(manifestList), { code: 'ENOENT' });

    const retainedId = { namespace: ['events'], name: 'retained' };
    const retained = await catalog.createTable(retainedId, schema, {
      properties: { 'gc.enabled': 'false' },
    });
    const retention = expiredTimes();
    await catalog.softDeleteTabular(
      retainedId, 'table', retention.expiresAt, retention.deletedAt,
    );
    assert.deepEqual(
      await catalog.purgeExpiredDeletedTabulars(10, Date.now()),
      { purged: 1, failed: 0 },
    );
    await assert.rejects(
      catalog.createTable(
        { namespace: ['events'], name: 'replacement' },
        schema,
        { location: retained.metadata.location },
      ),
      { icebergCode: 'INVALID_ARGUMENT' },
    );
  },
);

test('validates deletion records and restore state before reinserting objects',
  async (t) => {
    const { catalog } = await openCatalog(t);
    const id = { namespace: ['events'], name: 'records' };
    await catalog.createTable(id, schema);
    assert.throws(
      () => catalog.softDeleteTabular(id, 'function', 10, 1),
      { icebergCode: 'INVALID_ARGUMENT' },
    );
    assert.throws(
      () => catalog.softDeleteTabular(id, 'table', 1, 1),
      { icebergCode: 'INVALID_ARGUMENT' },
    );

    const deletion = catalog.softDeleteTabular(
      id, 'table', Date.now() + 60_000, Date.now(),
    );
    assert.ok(deletion);
    assert.equal(await catalog.restoreDeletedTabular('missing'), false);
    await assert.rejects(
      catalog.restoreDeletedTabular(deletion.id, -1),
      { icebergCode: 'INVALID_ARGUMENT' },
    );
    catalog.db.prepare(
      'UPDATE iceberg_catalog_deleted_tabulars SET purge_started = 1 ' +
        'WHERE catalog_name = ? AND deleted_id = ?',
    ).run('iceberg', deletion.id);
    await assert.rejects(
      catalog.restoreDeletedTabular(deletion.id),
      { icebergCode: 'INVALID_OPERATION' },
    );

    const expiredId = { namespace: ['events'], name: 'expired' };
    await catalog.createTable(expiredId, schema);
    const expiredTimesValue = expiredTimes();
    const expired = catalog.softDeleteTabular(
      expiredId,
      'table',
      expiredTimesValue.expiresAt,
      expiredTimesValue.deletedAt,
    );
    assert.ok(expired);
    await assert.rejects(
      catalog.restoreDeletedTabular(expired.id, expiredTimesValue.expiresAt),
      { icebergCode: 'CATALOG_NOT_FOUND' },
    );

    const malformedId = { namespace: ['events'], name: 'malformed' };
    await catalog.createTable(malformedId, schema);
    const malformed = catalog.softDeleteTabular(
      malformedId, 'table', Date.now() + 60_000, Date.now(),
    );
    assert.ok(malformed);
    catalog.db.prepare(
      'UPDATE iceberg_catalog_deleted_tabulars SET namespace_json = ? ' +
        'WHERE catalog_name = ? AND deleted_id = ?',
    ).run('{', 'iceberg', malformed.id);
    await assert.rejects(
      catalog.restoreDeletedTabular(malformed.id),
      { icebergCode: 'INVALID_METADATA' },
    );
    assert.throws(
      () => catalog.listDeletedTabularsPage({
        catalogName: 'iceberg', pageToken: '', pageSize: 10,
      }),
      { icebergCode: 'INVALID_METADATA' },
    );
  },
);
