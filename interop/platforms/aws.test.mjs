// AWS scenarios A1-A5: Glue Iceberg REST, Athena and S3 Tables. Uses the
import { connectGlueCatalog } from '../../dist/entrypoints/glue.js';
// default AWS credential chain. See docs/platform-scenarios.md.
import assert from 'node:assert/strict';
import { describe, test } from 'node:test';
import {
  athena,
  column,
  delegation,
  exactLong,
  longs,
  sandbox,
  uniqueName,
} from './engines.mjs';

const aws = sandbox(
  'ICEBERG_AWS_TEST',
  'REGION',
  ['GLUE_WAREHOUSE', 'NAMESPACE', 'LOCATION'],
  [
    'ATHENA_WORKGROUP',
    'ATHENA_OUTPUT',
    'S3TABLES_WAREHOUSE',
    'S3TABLES_NAMESPACE',
  ],
);
const keyed = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'id', type: 'long', required: true },
    { id: 2, name: 'region', type: 'string', required: false },
  ],
};

function connect(warehouse = aws.glueWarehouse) {
  return connectGlueCatalog({
    region: aws.region,
    warehouse,
    headers: delegation,
  });
}

async function temporaryTable(t, catalog, options = {}) {
  const namespace = options.namespace ?? aws.namespace;
  const id = { namespace: [namespace], name: uniqueName() };
  await catalog.createTable(id, {
    schema: options.schema ?? keyed,
    ...(options.partitionSpec && { partitionSpec: options.partitionSpec }),
    ...(options.managedLocation || {
      location: aws.location.replace(/\/+$/, '') + '/' + id.name,
    }),
    properties: { 'format-version': '2', ...options.properties },
  });
  t.after(() => catalog.dropTable(id, true));
  return id;
}

function athenaName(id) {
  return `"${id.namespace[0]}"."${id.name}"`;
}

describe('AWS Glue, Athena and S3 Tables', { skip: !aws }, () => {
  test('A1 Athena filters a partitioned table written through Glue',
    async (t) => {
    const catalog = await connect();
    const id = await temporaryTable(t, catalog, {
      partitionSpec: {
        'spec-id': 0,
        fields: [
          {
            'source-id': 2,
            'field-id': 1000,
            name: 'region',
            transform: 'identity',
          },
        ],
      },
    });
    const regions = ['ap', 'eu', 'us'];
    await catalog.append(id, [
      ...Array.from({ length: 30 }, (_, index) => ({
        id: BigInt(index),
        region: regions[index % 3],
      })),
      { id: exactLong, region: 'eu' },
    ]);
    assert.deepEqual(
      await athena(
        aws,
        'SELECT CAST(count(*) AS varchar) AS n, ' +
          'CAST(max(id) AS varchar) AS high FROM ' +
          athenaName(id) +
          " WHERE region = 'eu'",
      ),
      [{ n: '11', high: String(exactLong) }],
    );
  });

  test('A2 rows inserted by Athena are visible to our scans', async (t) => {
    const catalog = await connect();
    const id = await temporaryTable(t, catalog);
    await catalog.append(id, [{ id: 1n, region: 'ts' }]);
    await athena(
      aws,
      `INSERT INTO ${athenaName(id)} VALUES ` +
        `(2, 'athena'), (${exactLong}, 'athena')`,
      { rows: false },
    );
    const reopened = await connect();
    const loaded = await reopened.loadTableMetadata(id);
    assert.equal(loaded.metadata.snapshots.length, 2);
    assert.deepEqual(await column(reopened.scan(id)), [1n, 2n, exactLong]);
    assert.deepEqual(await column(reopened.scan(id), 'region'), [
      'athena',
      'athena',
      'ts',
    ]);
  });

  test('A3 Athena merge-on-read deletes are applied by our scans',
    async (t) => {
    const catalog = await connect();
    const id = await temporaryTable(t, catalog, {
      properties: { 'write.delete.mode': 'merge-on-read' },
    });
    await catalog.append(
      id,
      Array.from({ length: 20 }, (_, index) => ({
        id: BigInt(index + 1),
        region: 'eu',
      })),
    );
    await athena(aws, `DELETE FROM ${athenaName(id)} WHERE id <= 5`, {
      rows: false,
    });
    const reopened = await connect();
    const loaded = await reopened.loadTableMetadata(id);
    const summary = loaded.metadata.snapshots.at(-1).summary;
    assert.ok(
      Number(summary['added-delete-files'] ?? 0) > 0,
      'Expected Athena to write delete files',
    );
    assert.deepEqual(
      await column(reopened.scan(id)),
      Array.from({ length: 15 }, (_, index) => BigInt(index + 6)),
    );
    assert.equal(await reopened.countRows(id), 15n);
  });

  test('A4 S3 Tables through Glue federation create, append and scan', {
    skip:
      !aws?.s3tablesWarehouse &&
      'Set ICEBERG_AWS_TEST_S3TABLES_WAREHOUSE and _S3TABLES_NAMESPACE',
  }, async (t) => {
    assert.ok(aws.s3tablesNamespace, 'Set ICEBERG_AWS_TEST_S3TABLES_NAMESPACE');
    const catalog = await connect(aws.s3tablesWarehouse);
    const id = await temporaryTable(t, catalog, {
      namespace: aws.s3tablesNamespace,
      managedLocation: true,
    });
    const committed = await catalog.append(id, [
      { id: 1n, region: 'eu' },
      { id: exactLong, region: 'us' },
    ]);
    assert.ok(committed.metadataLocation?.startsWith('s3://'));
    const tables = await catalog.listTables(id.namespace);
    assert.ok(tables.some((candidate) => candidate.name === id.name));
    const reopened = await connect(aws.s3tablesWarehouse);
    assert.deepEqual(await column(reopened.scan(id)), [1n, exactLong]);
  });

  test('A5 concurrent appends from two clients both commit', async (t) => {
    const catalog = await connect();
    const id = await temporaryTable(t, catalog);
    const [left, right] = await Promise.all([connect(), connect()]);
    const batch = (start) =>
      Array.from({ length: 50 }, (_, index) => ({
        id: BigInt(start + index),
        region: 'eu',
      }));
    await Promise.all([
      left.append(id, batch(0), { retries: 8 }),
      right.append(id, batch(1000), { retries: 8 }),
    ]);
    const loaded = await (await connect()).loadTableMetadata(id);
    const [first, second] = loaded.metadata.snapshots;
    assert.equal(loaded.metadata.snapshots.length, 2);
    assert.equal(second['parent-snapshot-id'], first['snapshot-id']);
    const ids = await column(catalog.scan(id));
    assert.equal(ids.length, 100);
    assert.deepEqual(
      longs(
        await athena(
          aws,
          `SELECT CAST(count(*) AS varchar) AS id FROM ${athenaName(id)}`,
        ),
      ),
      [100n],
    );
  });
});
