// Databricks scenarios D1-D5: Unity Catalog Iceberg REST plus a Databricks
// SQL warehouse. See docs/platform-scenarios.md.
import assert from 'node:assert/strict';
import { describe, test } from 'node:test';
import { UnityCatalog } from '../../dist/entrypoints/unity-catalog.js';
import {
  compareValues,
  databricksSql,
  delegation,
  exactLong,
  rowsById,
  sandbox,
  uniqueName,
} from './engines.mjs';

const databricks = sandbox(
  'ICEBERG_DATABRICKS_TEST',
  'SQL_WAREHOUSE',
  ['URL', 'TOKEN', 'WAREHOUSE', 'NAMESPACE'],
  ['STORAGE'],
);
const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'id', type: 'long', required: true },
    { id: 2, name: 'label', type: 'string', required: false },
  ],
};

function connect() {
  const storage = databricks.storage ?? 's3';
  return UnityCatalog.connect({
    workspaceUrl: databricks.url,
    catalog: databricks.warehouse,
    credentials: {
      async authHeaders() {
        return [{
          key: 'Authorization',
          value: `Bearer ${databricks.token}`,
        }];
      },
    },
    headers: delegation,
    [storage]: {},
  });
}

async function temporaryTable(t, catalog) {
  const id = { namespace: [databricks.namespace], name: uniqueName() };
  await catalog.createTable(id, schema, {
    properties: { 'format-version': '2' },
  });
  t.after(() => catalog.dropTable(id, true));
  return id;
}

function sqlName(id) {
  return [databricks.warehouse, ...id.namespace, id.name]
    .map((part) => '`' + part.replaceAll('`', '``') + '`')
    .join('.');
}

function sql(statement) {
  return databricksSql(databricks, statement);
}

async function readRows(id) {
  return rowsById((await connect()).scan(id));
}

describe('Databricks Unity Catalog and SQL', { skip: !databricks }, () => {
  test('D1 Databricks SQL reads exact longs written through UC REST',
    async (t) => {
    const catalog = await connect();
    const id = await temporaryTable(t, catalog);
    await catalog.append(id, [
      { id: exactLong, label: 'ts' },
      { id: 7n, label: 'ts' },
    ]);
    const rows = await sql(
      `SELECT CAST(id AS STRING) AS id FROM ${sqlName(id)}`,
    );
    assert.deepEqual(
      rows.map((row) => BigInt(row.id)).sort(compareValues),
      [7n, exactLong],
    );
  });

  test('D2 rows inserted by Databricks SQL are visible to our scans',
    async (t) => {
    const catalog = await connect();
    const id = await temporaryTable(t, catalog);
    await catalog.append(id, [{ id: 1n, label: 'ts' }]);
    await sql(`INSERT INTO ${sqlName(id)} VALUES (2, 'dbsql')`);
    const loaded = await (await connect()).loadTableMetadata(id);
    assert.ok(loaded.metadata.snapshots.length >= 2);
    assert.deepEqual(await readRows(id), [
      { id: 1n, label: 'ts' },
      { id: 2n, label: 'dbsql' },
    ]);
  });

  test('D3 Databricks SQL deletes are applied by our scans', async (t) => {
    const catalog = await connect();
    const id = await temporaryTable(t, catalog);
    await catalog.append(
      id,
      Array.from({ length: 10 }, (_, index) => ({
        id: BigInt(index + 1),
        label: 'ts',
      })),
    );
    await sql(`DELETE FROM ${sqlName(id)} WHERE id > 7`);
    assert.deepEqual(
      (await readRows(id)).map((row) => row.id),
      [1n, 2n, 3n, 4n, 5n, 6n, 7n],
    );
    assert.equal(await (await connect()).countRows(id), 7n);
  });

  test('D4 a column added by Databricks SQL reads as null for old rows',
    async (t) => {
    const catalog = await connect();
    const id = await temporaryTable(t, catalog);
    await catalog.append(id, [{ id: 1n, label: 'ts' }]);
    await sql(`ALTER TABLE ${sqlName(id)} ADD COLUMN score DOUBLE`);
    await sql(
      `INSERT INTO ${sqlName(id)} (id, label, score) ` +
        "VALUES (2, 'dbsql', 1.5)",
    );
    const loaded = await (await connect()).loadTableMetadata(id);
    const current = loaded.metadata.schemas.find(
      (candidate) =>
        candidate['schema-id'] === loaded.metadata['current-schema-id'],
    );
    const score = current.fields.find((field) => field.name === 'score');
    assert.equal(score?.required, false);
    assert.ok(score.id > 2);
    assert.deepEqual(await readRows(id), [
      { id: 1n, label: 'ts', score: null },
      { id: 2n, label: 'dbsql', score: 1.5 },
    ]);
  });

  test('D5 history rewritten by a Databricks UPDATE stays readable',
    async (t) => {
    const catalog = await connect();
    const id = await temporaryTable(t, catalog);
    const before = await catalog.append(id, [
      { id: 1n, label: 'old' },
      { id: 2n, label: 'old' },
      { id: 3n, label: 'old' },
    ]);
    await sql(`UPDATE ${sqlName(id)} SET label = 'new' WHERE id <= 2`);
    const reopened = await connect();
    assert.deepEqual(
      (await readRows(id)).map((row) => row.label),
      ['new', 'new', 'old'],
    );
    const pinned = await rowsById(
      reopened.scan(id, {
        snapshotId: before.metadata['current-snapshot-id'],
      }),
    );
    assert.deepEqual(
      pinned.map((row) => row.label),
      ['old', 'old', 'old'],
    );
  });
});
