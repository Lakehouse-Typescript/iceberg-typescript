// GCP scenarios G1-G5: BigLake metastore Iceberg REST, GCS and BigQuery.
// See docs/platform-scenarios.md.
import assert from 'node:assert/strict';
import { randomBytes } from 'node:crypto';
import { describe, test } from 'node:test';
import { RestCatalog } from '../../dist/index.js';
import {
  bigQuery,
  column,
  delegation,
  exactLong,
  longs,
  rowsById,
  sandbox,
  uniqueName,
} from './engines.mjs';

const gcp = sandbox(
  'ICEBERG_GCP_TEST',
  'WAREHOUSE',
  ['TOKEN', 'PROJECT', 'NAMESPACE'],
  ['BIGQUERY_TABLE', 'BIGQUERY_LOCATION'],
);
const keyed = {
  type: 'struct',
  'schema-id': 0,
  fields: [{ id: 1, name: 'id', type: 'long', required: true }],
};
const day = 86_400_000_000n;
const march1 = 19_783n * day;

function connect() {
  return RestCatalog.connect(
    'https://biglake.googleapis.com/iceberg/v1/restcatalog',
    {
      warehouse: gcp.warehouse,
      token: gcp.token,
      headers: { ...delegation, 'x-goog-user-project': gcp.project },
      gcs: {},
    },
  );
}

async function temporaryTable(t, catalog, options = {}) {
  const id = { namespace: [gcp.namespace], name: uniqueName() };
  await catalog.createTable(id, {
    schema: options.schema ?? keyed,
    ...(options.partitionSpec && { partitionSpec: options.partitionSpec }),
    properties: { 'format-version': '2' },
  });
  t.after(() => catalog.dropTable(id, true));
  return id;
}

/** Renders the BigQuery name of a BigLake table from a template. */
function bigQueryName(id) {
  const catalog = gcp.warehouse.replace(/^gs:\/\//, '').split('/')[0];
  const template =
    gcp.bigqueryTable ?? '{project}.{catalog}.{namespace}.{table}';
  const name = template
    .replaceAll('{project}', gcp.project)
    .replaceAll('{catalog}', catalog)
    .replaceAll('{namespace}', id.namespace.join('.'))
    .replaceAll('{table}', id.name);
  return '`' + name.replaceAll('`', '') + '`';
}

function query(text) {
  return bigQuery(gcp, text);
}

describe('GCP BigLake, GCS and BigQuery', { skip: !gcp }, () => {
  test('G1 BigQuery reads exact longs written through BigLake',
    async (t) => {
    const catalog = await connect();
    const id = await temporaryTable(t, catalog);
    await catalog.append(id, [{ id: 1n }, { id: exactLong }]);
    const rows = await query(
      `SELECT CAST(id AS STRING) AS id FROM ${bigQueryName(id)}`,
    );
    assert.deepEqual(longs(rows), [1n, exactLong]);
  });

  test('G2 day partitions filter the same rows in BigQuery and our scan',
    async (t) => {
    const schema = {
      type: 'struct',
      'schema-id': 0,
      fields: [
        ...keyed.fields,
        { id: 2, name: 'at', type: 'timestamptz', required: true },
      ],
    };
    const catalog = await connect();
    const id = await temporaryTable(t, catalog, {
      schema,
      partitionSpec: {
        'spec-id': 0,
        fields: [
          {
            'source-id': 2,
            'field-id': 1000,
            name: 'at_day',
            transform: 'day',
          },
        ],
      },
    });
    await catalog.append(
      id,
      Array.from({ length: 6 }, (_, index) => ({
        id: BigInt(index + 1),
        at: march1 + BigInt(index % 3) * day + 3_600_000_000n,
      })),
    );
    const ours = await column(
      catalog.scan(id, {
        where: {
          op: 'and',
          predicates: [
            { op: 'gte', column: 'at', value: march1 + day },
            { op: 'lt', column: 'at', value: march1 + 2n * day },
          ],
        },
      }),
    );
    assert.deepEqual(ours, [2n, 5n]);
    const rows = await query(
      `SELECT CAST(id AS STRING) AS id FROM ${bigQueryName(id)} ` +
        "WHERE at >= TIMESTAMP '2024-03-02 00:00:00+00' " +
        "AND at < TIMESTAMP '2024-03-03 00:00:00+00'",
    );
    assert.deepEqual(longs(rows), ours);
  });

  test('G3 an added column reads as null for older rows everywhere',
    async (t) => {
    const catalog = await connect();
    const id = await temporaryTable(t, catalog);
    await catalog.append(id, [{ id: 1n }]);
    await catalog.updateSchema(id, (update) =>
      update.addColumn('note', 'string'),
    );
    await catalog.append(id, [{ id: 2n, note: 'added' }]);
    const reopened = await connect();
    assert.deepEqual(await rowsById(reopened.scan(id)), [
      { id: 1n, note: null },
      { id: 2n, note: 'added' },
    ]);
    const rows = await query(
      `SELECT CAST(id AS STRING) AS id, note FROM ${bigQueryName(id)}`,
    );
    rows.sort((left, right) => Number(BigInt(left.id) - BigInt(right.id)));
    assert.deepEqual(rows, [
      { id: '1', note: null },
      { id: '2', note: 'added' },
    ]);
  });

  test('G4 a multi-chunk GCS upload with vended credentials reads back',
    async (t) => {
    const schema = {
      type: 'struct',
      'schema-id': 0,
      fields: [
        ...keyed.fields,
        { id: 2, name: 'payload', type: 'string', required: true },
      ],
    };
    const catalog = await connect();
    const id = await temporaryTable(t, catalog, { schema });
    const count = 200_000;
    let probe;
    function* rows() {
      for (let index = 0; index < count; index++) {
        const payload = randomBytes(60).toString('hex');
        if (index === 123_456) {
          probe = payload;
        }
        yield { id: BigInt(index), payload };
      }
    }
    const committed = await catalog.append(id, rows());
    const summary = committed.metadata.snapshots.at(-1).summary;
    assert.ok(
      Number(summary['added-files-size']) > 8 * 1024 * 1024,
      'Expected more than 8 MiB of data files',
    );
    const reopened = await connect();
    assert.equal(await reopened.countRows(id), BigInt(count));
    const found = await Array.fromAsync(
      reopened.scan(id, {
        where: { op: 'eq', column: 'id', value: 123_456n },
      }),
    );
    assert.deepEqual(found, [{ id: 123_456n, payload: probe }]);
  });

  test('G5 expiry requires a guard and preserves snapshots',
    async (t) => {
    const catalog = await connect();
    const id = await temporaryTable(t, catalog);
    const first = await catalog.append(id, [{ id: 1n }]);
    await catalog.append(id, [{ id: 2n }]);
    await catalog.append(id, [{ id: 3n }]);
    await assert.rejects(
      catalog.expireSnapshots(id, {
        olderThan: Date.now() + 1000,
        retainLast: 1,
      }),
      { icebergCode: 'UNSUPPORTED_FEATURE' },
    );
    const reopened = await connect();
    assert.deepEqual(await column(reopened.scan(id, {
      snapshotId: first.metadata['current-snapshot-id'],
    })), [1n]);
    assert.deepEqual(await column(reopened.scan(id)), [1n, 2n, 3n]);
    assert.deepEqual(
      longs(
        await query(
          `SELECT CAST(COUNT(*) AS STRING) AS id FROM ${bigQueryName(id)}`,
        ),
      ),
      [3n],
    );
  });
});
