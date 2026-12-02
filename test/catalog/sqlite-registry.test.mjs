import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { test } from 'node:test';
import { pathToFileURL } from 'node:url';
import { SQLiteCatalogRegistry } from '../../dist/entrypoints/sql.js';
import {
  assertWarehouseRootIsAvailable,
  createProjectRecord,
  createWarehouseRecord,
  normalizeCatalogId,
  normalizeCatalogName,
  normalizeNameKey,
  normalizeWarehouseLocation,
  parseWarehouseRootKey,
  warehouseRootKeysOverlap,
} from '../../dist/catalog/sql/registry.js';

const projectId = '11111111-1111-4111-8111-111111111111';
const otherProjectId = '22222222-2222-4222-8222-222222222222';
const warehouseId = '33333333-3333-4333-8333-333333333333';
const otherWarehouseId = '44444444-4444-4444-8444-444444444444';

async function workspace(t) {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-catalog-registry-'));
  const database = join(root, 'registry.db');
  t.after(() => rm(root, { recursive: true, force: true }));
  return { root, database };
}

async function openRegistry(t, database) {
  const registry = await SQLiteCatalogRegistry.open(database);
  t.after(() => registry.close());
  return registry;
}

test('registry validators normalize IDs, names and warehouse roots', () => {
  assert.equal(
    normalizeCatalogId(projectId.toUpperCase(), 'project ID'),
    projectId,
  );
  assert.equal(
    normalizeCatalogName('warehouse-1', 'warehouse name'),
    'warehouse-1',
  );
  assert.equal(normalizeNameKey('KELVIN'), 'kelvin');
  assert.equal(
    createProjectRecord({ id: projectId, name: 'Data' }, 42).createdAt,
    42,
  );
  assert.deepEqual(
    createWarehouseRecord({
      id: warehouseId,
      projectId,
      name: 'Lake',
      storageLocation: 's3://bucket/warehouse',
      credentialRef: 'secret/ref',
    }, 43),
    {
      id: warehouseId,
      projectId,
      name: 'Lake',
      status: 'active',
      nameKey: 'lake',
      storageLocation: 's3://bucket/warehouse',
      storageRootKey: JSON.stringify(['s3:', 'bucket', 'warehouse']),
      credentialRef: 'secret/ref',
      catalogName: warehouseId,
      createdAt: 43,
    },
  );
  assert.equal(
    normalizeWarehouseLocation(new URL('s3://bucket/warehouse/')).rootKey,
    JSON.stringify(['s3:', 'bucket', 'warehouse']),
  );
  assert.deepEqual(
    parseWarehouseRootKey(JSON.stringify(['file', '', 'tmp', 'lake'])),
    ['file', '', 'tmp', 'lake'],
  );
  assert.equal(
    warehouseRootKeysOverlap(
      JSON.stringify(['file', '', 'tmp', 'lake']),
      JSON.stringify(['file', '', 'tmp', 'lake', 'nested']),
    ),
    true,
  );
  assert.equal(
    warehouseRootKeysOverlap(
      JSON.stringify(['file', '', 'tmp', 'lake']),
      JSON.stringify(['file', '', 'tmp', 'lake-other']),
    ),
    false,
  );
  assert.equal(
    warehouseRootKeysOverlap(
      JSON.stringify(['s3:', '//bucket', 'lake']),
      JSON.stringify(['s3:', '//other-bucket', 'lake']),
    ),
    false,
  );
  assertWarehouseRootIsAvailable(
    JSON.stringify(['file', '', 'tmp', 'free']),
    [JSON.stringify(['file', '', 'tmp', 'occupied'])],
  );

  for (const invalid of [
    '', '../escape', 'white space ', 'bad/name', 'bad\\name', 'line\nbreak',
  ]) {
    assert.throws(
      () => normalizeCatalogName(invalid, 'catalog name'),
      { icebergCode: 'INVALID_ARGUMENT' },
    );
  }
  for (const invalid of ['not-a-uuid', '', projectId + '/suffix']) {
    assert.throws(
      () => normalizeCatalogId(invalid, 'catalog ID'),
      { icebergCode: 'INVALID_ARGUMENT' },
    );
  }
  assert.throws(
    () => createProjectRecord(null),
    { icebergCode: 'INVALID_ARGUMENT' },
  );
  assert.throws(
    () => createProjectRecord({ id: projectId, name: 'Data' }, -1),
    { icebergCode: 'INVALID_ARGUMENT' },
  );
  assert.throws(
    () => createWarehouseRecord({
      projectId,
      name: 'Lake',
      storageLocation: 's3://bucket/lake',
      credentialRef: '  ',
    }),
    { icebergCode: 'INVALID_ARGUMENT' },
  );
  assert.throws(() => parseWarehouseRootKey('not-json'), {
    icebergCode: 'INTERNAL_ERROR',
  });
  assert.throws(() => parseWarehouseRootKey('[]'), {
    icebergCode: 'INTERNAL_ERROR',
  });
  assert.throws(
    () => assertWarehouseRootIsAvailable(
      JSON.stringify(['file', '', 'tmp', 'lake']),
      [JSON.stringify(['file', '', 'tmp', 'lake', 'nested'])],
    ),
    { icebergCode: 'INVALID_ARGUMENT' },
  );
});

test('SQLite registry persists projects and warehouses', async (t) => {
  const { database, root } = await workspace(t);
  const registry = await openRegistry(t, database);
  const project = await registry.createProject({ id: projectId, name: 'Data' });
  assert.deepEqual(await registry.getProject(projectId), project);
  assert.deepEqual(await registry.getProjectByName('DATA'), project);
  assert.deepEqual(await registry.listProjects(), [project]);

  const storageLocation = join(root, 'warehouse');
  const warehouse = await registry.createWarehouse({
    id: warehouseId,
    projectId,
    name: 'Lake',
    storageLocation,
    credentialRef: 'cloud/secret',
  });
  assert.equal(warehouse.status, 'active');
  assert.equal(warehouse.catalogName, warehouseId);
  assert.deepEqual(await registry.getWarehouse(warehouseId), warehouse);
  assert.deepEqual(await registry.listWarehouses(projectId), [warehouse]);
  assert.deepEqual(await registry.resolveWarehouse(warehouseId), warehouse);
  assert.deepEqual(await registry.resolveWarehouse('Data/Lake'), warehouse);
  assert.deepEqual(
    await registry.resolveWarehouse(projectId + '/Lake'),
    warehouse,
  );
  assert.equal(await registry.resolveWarehouse(), undefined);
  assert.equal(await registry.resolveWarehouse(otherWarehouseId), undefined);

  const renamed = await registry.renameProject(projectId, 'Analytics');
  assert.deepEqual(await registry.getProjectByName('analytics'), renamed);
  const renamedWarehouse = await registry.renameWarehouse(
    warehouseId,
    'Archive',
  );
  assert.equal(renamedWarehouse.name, 'Archive');
  assert.equal(await registry.resolveWarehouse('Data/Archive'), undefined);
  assert.deepEqual(
    await registry.resolveWarehouse('Analytics/Archive'),
    renamedWarehouse,
  );
  const inactive = await registry.setWarehouseStatus(warehouseId, 'inactive');
  assert.equal(inactive.status, 'inactive');
  assert.equal(await registry.resolveWarehouse(warehouseId), undefined);
  assert.equal(await registry.resolveWarehouse('Analytics/Archive'), undefined);
  const active = await registry.setWarehouseStatus(warehouseId, 'active');
  assert.equal(active.status, 'active');
});

test('SQLite registry enforces ownership and root boundaries', async (t) => {
  const { database, root } = await workspace(t);
  const registry = await openRegistry(t, database);
  await registry.createProject({ id: projectId, name: 'Data' });
  await registry.createProject({ id: otherProjectId, name: 'Other' });

  await assert.rejects(
    registry.createProject({ id: otherWarehouseId, name: 'dAtA' }),
    /UNIQUE constraint failed/,
  );
  await assert.rejects(
    registry.createWarehouse({
      id: warehouseId,
      projectId: otherWarehouseId,
      name: 'Missing project',
      storageLocation: join(root, 'missing-project'),
    }),
    { icebergCode: 'CATALOG_NOT_FOUND' },
  );

  await registry.createWarehouse({
    id: warehouseId,
    projectId,
    name: 'Lake',
    storageLocation: join(root, 'warehouse'),
  });
  await assert.rejects(
    registry.createWarehouse({
      id: otherWarehouseId,
      projectId,
      name: 'lake',
      storageLocation: join(root, 'second'),
    }),
    /UNIQUE constraint failed/,
  );
  await assert.rejects(
    registry.createWarehouse({
      id: otherWarehouseId,
      projectId: otherProjectId,
      name: 'Nested',
      storageLocation: join(root, 'warehouse', 'nested'),
    }),
    { icebergCode: 'INVALID_ARGUMENT' },
  );
  await assert.rejects(
    registry.setWarehouseStatus(warehouseId, 'paused'),
    { icebergCode: 'INVALID_ARGUMENT' },
  );
  await assert.rejects(
    registry.setWarehouseStatus(otherWarehouseId, 'active'),
    { icebergCode: 'CATALOG_NOT_FOUND' },
  );
  await assert.rejects(
    registry.renameProject(otherProjectId, 'Data'),
    /UNIQUE constraint failed/,
  );
  await assert.rejects(
    registry.renameProject(otherWarehouseId, 'Missing'),
    { icebergCode: 'CATALOG_NOT_FOUND' },
  );
  await assert.rejects(
    registry.renameWarehouse(otherWarehouseId, 'Missing'),
    { icebergCode: 'CATALOG_NOT_FOUND' },
  );
  await assert.rejects(
    registry.createWarehouse({
      id: warehouseId,
      projectId: otherProjectId,
      name: 'Same name in a different project',
      storageLocation: join(root, 'other-warehouse'),
    }),
    /UNIQUE constraint failed/,
  );

  await assert.rejects(registry.listWarehouses(otherWarehouseId), {
    icebergCode: 'CATALOG_NOT_FOUND',
  });
  await assert.rejects(registry.resolveWarehouse(''), {
    icebergCode: 'INVALID_ARGUMENT',
  });
  await assert.rejects(registry.resolveWarehouse('/warehouse'), {
    icebergCode: 'INVALID_ARGUMENT',
  });
  await assert.rejects(registry.resolveWarehouse(projectId + '/Lake/extra'), {
    icebergCode: 'INVALID_ARGUMENT',
  });
});

test('SQLite registry upgrades warehouse status and root keys', async (t) => {
  const { database, root } = await workspace(t);
  const legacyDb = new DatabaseSync(database);
  const legacyLocation = join(root, 'legacy-warehouse');
  try {
    legacyDb.exec(
      'CREATE TABLE iceberg_catalog_projects (' +
        'project_id TEXT PRIMARY KEY, name TEXT NOT NULL, ' +
        'name_key TEXT NOT NULL UNIQUE, created_at_ms INTEGER NOT NULL);' +
      'CREATE TABLE iceberg_catalog_warehouses (' +
        'warehouse_id TEXT PRIMARY KEY, project_id TEXT NOT NULL, ' +
        'name TEXT NOT NULL, name_key TEXT NOT NULL, ' +
        'catalog_name TEXT NOT NULL UNIQUE, storage_location TEXT NOT NULL, ' +
        'storage_root_key TEXT NOT NULL, credential_ref TEXT, ' +
        'created_at_ms INTEGER NOT NULL, UNIQUE (project_id, name_key), ' +
        'FOREIGN KEY (project_id) REFERENCES ' +
        'iceberg_catalog_projects(project_id));',
    );
    legacyDb.prepare(
      'INSERT INTO iceberg_catalog_projects VALUES (?, ?, ?, ?)',
    ).run(projectId, 'Data', 'data', Date.now());
    legacyDb.prepare(
      'INSERT INTO iceberg_catalog_warehouses VALUES (' +
        '?, ?, ?, ?, ?, ?, ?, ?, ?)',
    ).run(
      warehouseId,
      projectId,
      'Lake',
      'lake',
      warehouseId,
      legacyLocation,
      '[]',
      null,
      Date.now(),
    );
  } finally {
    legacyDb.close();
  }

  const registry = await openRegistry(t, pathToFileURL(database));
  const legacyWarehouse = await registry.getWarehouse(warehouseId);
  assert.equal(legacyWarehouse.status, 'active');
  assert.deepEqual(
    await registry.resolveWarehouse(warehouseId),
    legacyWarehouse,
  );
  const rootKey = normalizeWarehouseLocation(legacyLocation).rootKey;
  await assert.rejects(
    registry.createWarehouse({
      id: otherWarehouseId,
      projectId,
      name: 'Overlapping',
      storageLocation: join(legacyLocation, 'nested'),
    }),
    { icebergCode: 'INVALID_ARGUMENT' },
  );

  const reopenedDb = new DatabaseSync(database);
  try {
    const row = reopenedDb.prepare(
      'SELECT storage_root_key, status FROM iceberg_catalog_warehouses ' +
        'WHERE warehouse_id = ?',
    ).get(warehouseId);
    assert.equal(row.storage_root_key, rootKey);
    assert.equal(row.status, 'active');
  } finally {
    reopenedDb.close();
  }
});
