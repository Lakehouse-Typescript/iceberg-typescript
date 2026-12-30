import assert from 'node:assert/strict';
import { test } from 'node:test';
import { PostgreSQLCatalogRegistry } from
  '../../../dist/catalog/sql/postgres/catalog/registry.js';

const firstProject = '10000000-0000-4000-8000-000000000001';
const secondProject = '10000000-0000-4000-8000-000000000002';
const missingProject = '30000000-0000-4000-8000-000000000001';
const firstWarehouse = '20000000-0000-4000-8000-000000000001';
const secondWarehouse = '20000000-0000-4000-8000-000000000002';
const thirdWarehouse = '20000000-0000-4000-8000-000000000003';
const missingWarehouse = '20000000-0000-4000-8000-000000000099';

function uniqueError() {
  const error = new Error('duplicate key');
  error.code = '23505';
  return error;
}

function database(seed = {}) {
  const calls = [];
  const projects = new Map((seed.projects ?? []).map((value) => [
    value.project_id,
    { ...value },
  ]));
  const warehouses = new Map((seed.warehouses ?? []).map((value) => [
    value.warehouse_id,
    { ...value },
  ]));
  const projectRows = () => [...projects.values()];
  const warehouseRows = () => [...warehouses.values()];
  const rows = (items) => ({ rows: items, rowCount: items.length });

  async function query(sql, values = []) {
    calls.push({ sql, values });
    if (sql.includes('SELECT warehouse_id, storage_location FROM')) {
      return rows(warehouseRows());
    }
    if (sql.includes('SELECT storage_root_key FROM')) {
      return rows(
        warehouseRows().map(({ storage_root_key: storageRootKey }) => ({
          storage_root_key: storageRootKey,
        })),
      );
    }
    if (sql.includes(
      'UPDATE iceberg_catalog_warehouses SET storage_root_key'
    )) {
      const [rootKey, id] = values;
      const value = warehouses.get(id);
      if (value) {
        value.storage_root_key = rootKey;
      }
      return rows(value ? [value] : []);
    }
    if (sql.startsWith('INSERT INTO iceberg_catalog_projects')) {
      const [id, name, nameKey, createdAt] = values;
      if (projects.has(id) || projectRows().some((row) =>
        row.name_key === nameKey
      )) {
        throw uniqueError();
      }
      projects.set(id, {
        project_id: id,
        name,
        name_key: nameKey,
        created_at_ms: createdAt,
      });
      return rows([]);
    }
    if (sql.startsWith('UPDATE iceberg_catalog_projects')) {
      const [name, nameKey, id] = values;
      const value = projects.get(id);
      if (!value) {
        return rows([]);
      }
      if (projectRows().some((row) =>
        row.project_id !== id && row.name_key === nameKey
      )) {
        throw uniqueError();
      }
      value.name = name;
      value.name_key = nameKey;
      return rows([value]);
    }
    if (sql.includes('SELECT 1 AS found FROM iceberg_catalog_projects')) {
      return rows(projects.has(values[0]) ? [{ found: 1 }] : []);
    }
    if (sql.startsWith('SELECT project_id, name, created_at_ms')) {
      let result = projectRows();
      if (sql.includes('WHERE project_id = $1')) {
        result = result.filter((row) => row.project_id === values[0]);
      } else if (sql.includes('WHERE name_key = $1')) {
        result = result.filter((row) => row.name_key === values[0]);
      } else {
        result = result.sort((left, right) =>
          left.name_key.localeCompare(right.name_key) ||
          left.project_id.localeCompare(right.project_id)
        );
      }
      return rows(result);
    }
    if (sql.startsWith('INSERT INTO iceberg_catalog_warehouses')) {
      const [id, projectId, name, nameKey, catalogName, location, rootKey,
        credentialRef, createdAt] = values;
      if (!projects.has(projectId)) {
        const error = new Error('missing project');
        error.code = '23503';
        throw error;
      }
      if (warehouses.has(id) || warehouseRows().some((row) =>
        row.catalog_name === catalogName ||
        row.project_id === projectId && row.name_key === nameKey
      )) {
        throw uniqueError();
      }
      warehouses.set(id, {
        warehouse_id: id,
        project_id: projectId,
        name,
        name_key: nameKey,
        catalog_name: catalogName,
        storage_location: location,
        storage_root_key: rootKey,
        credential_ref: credentialRef,
        created_at_ms: createdAt,
        status: 'active',
      });
      return rows([]);
    }
    if (sql.startsWith('UPDATE iceberg_catalog_warehouses SET name')) {
      const [name, nameKey, id] = values;
      const value = warehouses.get(id);
      if (!value) {
        return rows([]);
      }
      if (warehouseRows().some((row) =>
        row.warehouse_id !== id && row.project_id === value.project_id &&
        row.name_key === nameKey
      )) {
        throw uniqueError();
      }
      value.name = name;
      value.name_key = nameKey;
      return rows([value]);
    }
    if (sql.startsWith('UPDATE iceberg_catalog_warehouses SET status')) {
      const [status, id] = values;
      const value = warehouses.get(id);
      if (!value) {
        return rows([]);
      }
      value.status = status;
      return rows([value]);
    }
    if (sql.startsWith('SELECT warehouse_id, project_id, name, catalog_name')) {
      let result = warehouseRows();
      if (sql.includes('WHERE warehouse_id = $1')) {
        result = result.filter((row) => row.warehouse_id === values[0]);
      } else if (sql.includes('WHERE project_id = $1 AND name_key = $2')) {
        result = result.filter((row) =>
          row.project_id === values[0] && row.name_key === values[1] &&
          row.status === 'active'
        );
      } else if (sql.includes('WHERE storage_root_key = $1')) {
        result = result.filter((row) =>
          row.storage_root_key === values[0] && row.status === 'active'
        );
      } else if (sql.includes("WHERE name_key = $1 AND status = 'active'")) {
        result = result.filter((row) =>
          row.name_key === values[0] && row.status === 'active'
        ).sort((left, right) =>
          left.warehouse_id.localeCompare(right.warehouse_id)
        ).slice(0, 2);
      } else if (sql.includes('WHERE project_id = $1')) {
        result = result.filter((row) => row.project_id === values[0]).sort(
          (left, right) => left.name_key.localeCompare(right.name_key) ||
            left.warehouse_id.localeCompare(right.warehouse_id),
        );
      }
      return rows(result);
    }
    return rows([]);
  }

  return {
    calls,
    projects,
    warehouses,
    pool: {
      query,
      async connect() {
        return { query, release() {} };
      },
    },
  };
}

test('PostgreSQL registry migrates roots and manages project warehouses',
  async () => {
    const legacy = {
      warehouse_id: thirdWarehouse,
      project_id: firstProject,
      name: 'legacy',
      name_key: 'legacy',
      catalog_name: thirdWarehouse,
      storage_location: 's3://legacy-bucket/warehouse/',
      storage_root_key: '["old","root"]',
      credential_ref: null,
      created_at_ms: 5,
      status: 'inactive',
    };
    const db = database({ warehouses: [legacy] });
    const registry = await PostgreSQLCatalogRegistry.open(db.pool);
    assert.notEqual(
      db.warehouses.get(thirdWarehouse).storage_root_key,
      legacy.storage_root_key,
    );

    const first = await registry.createProject({
      id: firstProject.toUpperCase(),
      name: 'Research',
    });
    const second = await registry.createProject({
      id: secondProject,
      name: 'Analytics',
    });
    assert.equal(first.id, firstProject);
    assert.equal(second.name, 'Analytics');
    assert.deepEqual(
      (await registry.listProjects()).map(({ name }) => name),
      ['Analytics', 'Research'],
    );
    assert.equal((await registry.getProject(firstProject)).name, 'Research');
    assert.equal(
      (await registry.getProjectByName('research')).id,
      firstProject,
    );
    assert.equal(await registry.getProject(missingProject), undefined);

    const primary = await registry.createWarehouse({
      id: firstWarehouse,
      projectId: firstProject,
      name: 'primary',
      storageLocation: 's3://warehouse/main/',
      credentialRef: 'secret/main',
    });
    const reports = await registry.createWarehouse({
      id: secondWarehouse,
      projectId: firstProject,
      name: 'reports',
      storageLocation: 's3://reports/warehouse/',
    });
    const crossProject = await registry.createWarehouse({
      id: '20000000-0000-4000-8000-000000000004',
      projectId: secondProject,
      name: 'primary',
      storageLocation: 's3://archive/warehouse/',
    });
    assert.equal(primary.credentialRef, 'secret/main');
    assert.equal(reports.credentialRef, undefined);
    assert.equal((await registry.listWarehouses(firstProject)).length, 3);
    assert.equal((await registry.getWarehouse(firstWarehouse)).name, 'primary');
    assert.equal(
      (await registry.getWarehouse(thirdWarehouse)).status,
      'inactive',
    );
    await assert.rejects(registry.listWarehouses(missingProject), {
      icebergCode: 'CATALOG_NOT_FOUND',
    });

    await assert.rejects(registry.createWarehouse({
      projectId: missingProject,
      name: 'orphan',
      storageLocation: 's3://orphan/warehouse/',
    }), { icebergCode: 'CATALOG_NOT_FOUND' });
    await assert.rejects(registry.createWarehouse({
      projectId: firstProject,
      name: 'nested',
      storageLocation: 's3://warehouse/main/child/',
    }), { icebergCode: 'INVALID_ARGUMENT' });
    await assert.rejects(registry.createWarehouse({
      projectId: firstProject,
      name: 'bad-reference',
      storageLocation: 's3://separate/warehouse/',
      credentialRef: '  ',
    }), { icebergCode: 'INVALID_ARGUMENT' });

    await assert.rejects(registry.createProject({
      id: firstProject,
      name: 'Different',
    }), { icebergCode: 'CATALOG_ALREADY_EXISTS' });
    await assert.rejects(registry.renameProject(firstProject, 'ANALYTICS'),
      { icebergCode: 'CATALOG_ALREADY_EXISTS' });
    assert.equal(
      (await registry.renameProject(firstProject, 'Research Data')).name,
      'Research Data',
    );
    await assert.rejects(registry.renameProject(thirdWarehouse, 'Missing'), {
      icebergCode: 'CATALOG_NOT_FOUND',
    });

    await assert.rejects(registry.createWarehouse({
      id: firstWarehouse,
      projectId: firstProject,
      name: 'different',
      storageLocation: 's3://another/warehouse/',
    }), { icebergCode: 'CATALOG_ALREADY_EXISTS' });
    await assert.rejects(registry.renameWarehouse(secondWarehouse, 'primary'), {
      icebergCode: 'CATALOG_ALREADY_EXISTS',
    });
    assert.equal(
      (await registry.renameWarehouse(secondWarehouse, 'reports-v2')).name,
      'reports-v2',
    );
    await assert.rejects(
      registry.renameWarehouse(missingWarehouse, 'missing'),
      { icebergCode: 'CATALOG_NOT_FOUND' },
    );
    assert.equal(
      (await registry.setWarehouseStatus(firstWarehouse, 'inactive')).status,
      'inactive',
    );
    await assert.rejects(
      registry.setWarehouseStatus(firstWarehouse, 'paused'),
      { icebergCode: 'INVALID_ARGUMENT' },
    );
    await assert.rejects(
      registry.setWarehouseStatus(missingWarehouse, 'active'),
      { icebergCode: 'CATALOG_NOT_FOUND' },
    );
    assert.equal(
      (await registry.setWarehouseStatus(thirdWarehouse, 'active')).status,
      'active',
    );

    assert.equal(await registry.resolveWarehouse(), undefined);
    assert.equal(
      (await registry.resolveWarehouse(reports.id)).name,
      'reports-v2',
    );
    assert.equal(await registry.resolveWarehouse(primary.id), undefined);
    assert.equal(
      (await registry.resolveWarehouse('Research Data/reports-v2')).id,
      reports.id,
    );
    assert.equal((await registry.resolveWarehouse(
      firstProject + '/reports-v2',
    )).id, reports.id);
    assert.equal((await registry.resolveWarehouse('primary')).id,
      crossProject.id);
    await assert.rejects(registry.resolveWarehouse(''),
      { icebergCode: 'INVALID_ARGUMENT' });
    await assert.rejects(registry.resolveWarehouse('project/name/extra'),
      { icebergCode: 'INVALID_ARGUMENT' });
    assert.ok(db.calls.some(({ sql }) =>
      sql.includes("pg_advisory_xact_lock(hashtext('Iceberg warehouse roots')")
    ));
  },
);

test('PostgreSQL registry rejects corrupt rows and maps unique conflicts',
  async () => {
    const db = database({
      projects: [{
        project_id: firstProject,
        name: 'Broken',
        name_key: 'broken',
        created_at_ms: 'not-a-time',
      }],
      warehouses: [{
        warehouse_id: firstWarehouse,
        project_id: firstProject,
        name: 'broken',
        name_key: 'broken',
        catalog_name: firstWarehouse,
        storage_location: 's3://warehouse/broken/',
        storage_root_key: '[]',
        credential_ref: 7,
        created_at_ms: 1,
        status: 'unknown',
      }],
    });
    const registry = await PostgreSQLCatalogRegistry.open(db.pool);
    await assert.rejects(registry.getProject(firstProject),
      { icebergCode: 'INTERNAL_ERROR' });
    await assert.rejects(registry.getWarehouse(firstWarehouse),
      { icebergCode: 'INTERNAL_ERROR' });

    await assert.rejects(registry.createProject({
      name: '  padded  ',
    }), { icebergCode: 'INVALID_ARGUMENT' });
    await assert.rejects(registry.renameProject('bad-id', 'New name'),
      { icebergCode: 'INVALID_ARGUMENT' });
    await assert.rejects(registry.getWarehouse('bad-id'),
      { icebergCode: 'INVALID_ARGUMENT' });
  },
);
