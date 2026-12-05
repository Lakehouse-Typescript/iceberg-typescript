import assert from 'node:assert/strict';
import { access, mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { SQLiteCatalog } from '../../dist/entrypoints/sql.js';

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
