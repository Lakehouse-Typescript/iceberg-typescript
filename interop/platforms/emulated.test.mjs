// Emulated versions of the AWS (A1-A5), Databricks (D1-D5) and GCP (G1-G5)
// scenarios. An Apache Iceberg Java REST catalog stands in for Glue, Unity
// Catalog and BigLake, and Iceberg Java makes the inserts, deletes, updates,
// schema changes and reads that Athena, Databricks SQL and BigQuery would
// make. Storage is the local file system, so cloud storage protocols, IAM
// and credential vending are not covered here.
//
// Requires a JDK and the Java harness classpath:
//   cd interop && mvn -q dependency:build-classpath \
//     -Dmdep.outputFile=target/classpath.txt
import assert from 'node:assert/strict';
import { randomBytes } from 'node:crypto';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { after, before, describe, test } from 'node:test';
import { RestCatalog } from '../../dist/index.js';
import { UnityCatalog } from '../../dist/entrypoints/unity-catalog.js';
import {
  compileEmulator,
  emulatorUnavailable as skip,
  runEngine,
  startEmulator,
} from './emulator/emulator.mjs';
import {
  column,
  compareValues,
  exactLong,
  rowsById,
  uniqueName,
} from './engines.mjs';

const namespace = ['it'];
const federatedWarehouse = '123456789012:s3tablescatalog/emulated';
const day = 86_400_000_000n;
const march1 = 19_783n * day;
const keyed = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'id', type: 'long', required: true },
    { id: 2, name: 'label', type: 'string', required: false },
  ],
};

let workspace;
let server;
let uri;
let classpath;

/** Runs one Iceberg Java engine command against the emulated catalog. */
function engine(command, input) {
  return runEngine(classpath, command, { uri, namespace, ...input });
}

function unityEngine(command, input) {
  return runEngine(classpath, command, {
    uri,
    warehouse: 'main',
    namespace,
    ...input,
  });
}

function connect(warehouse) {
  return RestCatalog.connect(uri, {
    allowLocalFileIO: true,
    ...(warehouse && { warehouse }),
  });
}

function connectUnityCatalog() {
  return UnityCatalog.connect({
    workspaceUrl: uri,
    catalog: 'main',
    credentials: {
      async authHeaders() {
        return [{ key: 'Authorization', value: 'Bearer emulator' }];
      },
    },
    allowLocalFileIO: true,
    async fetch(input, init) {
      const url = new URL(input);
      assert.equal(url.origin, new URL(uri).origin);
      assert.equal(
        new Headers(init?.headers).get('authorization'),
        'Bearer emulator',
      );
      const pathPrefix = [
        '^/api/2\\.1/unity-catalog/iceberg-rest',
        '(?:/catalogs/main)?(?=/v1/)',
      ].join('');
      const path = url.pathname.replace(
        new RegExp(pathPrefix),
        '',
      );
      assert.notEqual(path, url.pathname);
      url.pathname = path;
      return fetch(url, init);
    },
  });
}

async function temporaryTable(t, catalog, options = {}) {
  const id = { namespace, name: uniqueName() };
  await catalog.createTable(id, options.schema ?? keyed, {
    ...(options.partitionSpec && { partitionSpec: options.partitionSpec }),
    properties: { 'format-version': '2', ...options.properties },
  });
  t.after(() => catalog.dropTable(id, true));
  return id;
}

function engineIds(rows) {
  return rows.map((row) => BigInt(row.id)).sort(compareValues);
}

before(async () => {
  if (skip) {
    return;
  }
  workspace = await mkdtemp(join(tmpdir(), 'iceberg-emulator-'));
  classpath = await compileEmulator(join(workspace, 'classes'));
  const started = await startEmulator(classpath, {
    warehouse: join(workspace, 'warehouse'),
  });
  server = started.child;
  uri = started.uri;
  await (await connect()).createNamespace(namespace);
  await (await connect(federatedWarehouse)).createNamespace(namespace);
  await (await connectUnityCatalog()).createNamespace(namespace);
});

after(async () => {
  server?.kill();
  if (workspace) {
    await rm(workspace, { recursive: true, force: true });
  }
});

describe('AWS scenarios against emulated Glue and Athena', { skip }, () => {
  test('A1 (emulated) engine filters a partitioned table we wrote',
    async (t) => {
    const catalog = await connect();
    const id = await temporaryTable(t, catalog, {
      partitionSpec: {
        'spec-id': 0,
        fields: [
          {
            'source-id': 2,
            'field-id': 1000,
            name: 'label',
            transform: 'identity',
          },
        ],
      },
    });
    const regions = ['ap', 'eu', 'us'];
    await catalog.append(id, [
      ...Array.from({ length: 30 }, (_, index) => ({
        id: BigInt(index),
        label: regions[index % 3],
      })),
      { id: exactLong, label: 'eu' },
    ]);
    const rows = await engine('scan', {
      table: id.name,
      where: { op: 'eq', column: 'label', value: 'eu' },
    });
    assert.equal(rows.length, 11);
    assert.equal(engineIds(rows).at(-1), exactLong);
  });

  test('A2 (emulated) rows inserted by the engine are visible to us',
    async (t) => {
    const catalog = await connect();
    const id = await temporaryTable(t, catalog);
    await catalog.append(id, [{ id: 1n, label: 'ts' }]);
    await engine('insert', {
      table: id.name,
      rows: [
        { id: 2n, label: 'engine' },
        { id: exactLong, label: 'engine' },
      ],
    });
    const reopened = await connect();
    const loaded = await reopened.loadTableMetadata(id);
    assert.equal(loaded.metadata.snapshots.length, 2);
    assert.deepEqual(await column(reopened.scan(id)), [1n, 2n, exactLong]);
    assert.deepEqual(await column(reopened.scan(id), 'label'), [
      'engine',
      'engine',
      'ts',
    ]);
  });

  test('A3 (emulated) engine merge-on-read deletes are applied by us',
    async (t) => {
    const catalog = await connect();
    const id = await temporaryTable(t, catalog, {
      properties: { 'write.delete.mode': 'merge-on-read' },
    });
    await catalog.append(
      id,
      Array.from({ length: 20 }, (_, index) => ({
        id: BigInt(index + 1),
        label: 'eu',
      })),
    );
    await engine('delete', {
      table: id.name,
      where: { op: 'lte', column: 'id', value: 5n },
    });
    const reopened = await connect();
    const loaded = await reopened.loadTableMetadata(id);
    const summary = loaded.metadata.snapshots.at(-1).summary;
    assert.equal(summary['added-position-deletes'], '5');
    assert.deepEqual(
      await column(reopened.scan(id)),
      Array.from({ length: 15 }, (_, index) => BigInt(index + 6)),
    );
    assert.equal(await reopened.countRows(id), 15n);
  });

  test('A4 (emulated) a federated warehouse negotiates its own prefix',
    async (t) => {
    const catalog = await connect(federatedWarehouse);
    const id = await temporaryTable(t, catalog);
    const committed = await catalog.append(id, [
      { id: 1n, label: 'eu' },
      { id: exactLong, label: 'us' },
    ]);
    assert.match(
      committed.metadataLocation,
      /catalogs_123456789012_s3tablescatalog_emulated/,
    );
    const tables = await catalog.listTables(namespace);
    assert.ok(tables.some((candidate) => candidate.name === id.name));
    assert.equal(await (await connect()).tableExists(id), false);
    const reopened = await connect(federatedWarehouse);
    assert.deepEqual(await column(reopened.scan(id)), [1n, exactLong]);
  });

  test('A5 (emulated) concurrent appends from two clients both commit',
    async (t) => {
    const catalog = await connect();
    const id = await temporaryTable(t, catalog);
    const [left, right] = await Promise.all([connect(), connect()]);
    const batch = (start) =>
      Array.from({ length: 50 }, (_, index) => ({
        id: BigInt(start + index),
        label: 'eu',
      }));
    await Promise.all([
      left.append(id, batch(0), { retries: 8 }),
      right.append(id, batch(1000), { retries: 8 }),
    ]);
    const loaded = await (await connect()).loadTableMetadata(id);
    const [first, second] = loaded.metadata.snapshots;
    assert.equal(loaded.metadata.snapshots.length, 2);
    assert.equal(second['parent-snapshot-id'], first['snapshot-id']);
    assert.equal((await column(catalog.scan(id))).length, 100);
    assert.equal((await engine('scan', { table: id.name })).length, 100);
  });
});

describe('Databricks scenarios against emulated Unity Catalog', {
  skip,
}, () => {
  test('D1 (emulated) the engine reads exact longs we wrote', async (t) => {
    const catalog = await connectUnityCatalog();
    const id = await temporaryTable(t, catalog);
    await catalog.append(id, [
      { id: exactLong, label: 'ts' },
      { id: 7n, label: 'ts' },
    ]);
    assert.deepEqual(engineIds(await unityEngine('scan', { table: id.name })), [
      7n,
      exactLong,
    ]);
  });

  test('D2 (emulated) engine inserts are visible to us', async (t) => {
    const catalog = await connectUnityCatalog();
    const id = await temporaryTable(t, catalog);
    await catalog.append(id, [{ id: 1n, label: 'ts' }]);
    await unityEngine('insert', {
      table: id.name,
      rows: [{ id: 2n, label: 'dbsql' }],
    });
    assert.deepEqual(await rowsById((await connectUnityCatalog()).scan(id)), [
      { id: 1n, label: 'ts' },
      { id: 2n, label: 'dbsql' },
    ]);
  });

  test('D3 (emulated) engine deletes are applied by us', async (t) => {
    const catalog = await connectUnityCatalog();
    const id = await temporaryTable(t, catalog);
    await catalog.append(
      id,
      Array.from({ length: 10 }, (_, index) => ({
        id: BigInt(index + 1),
        label: 'ts',
      })),
    );
    await unityEngine('delete', {
      table: id.name,
      where: { op: 'gt', column: 'id', value: 7n },
    });
    const reopened = await connectUnityCatalog();
    assert.deepEqual(
      await column(reopened.scan(id)),
      [1n, 2n, 3n, 4n, 5n, 6n, 7n],
    );
    assert.equal(await reopened.countRows(id), 7n);
  });

  test('D4 (emulated) a column the engine adds reads as null for old rows',
    async (t) => {
    const catalog = await connectUnityCatalog();
    const id = await temporaryTable(t, catalog);
    await catalog.append(id, [{ id: 1n, label: 'ts' }]);
    await unityEngine('add-column', {
      table: id.name,
      name: 'score',
      type: 'double',
    });
    await unityEngine('insert', {
      table: id.name,
      rows: [{ id: 2n, label: 'dbsql', score: 1.5 }],
    });
    const reopened = await connectUnityCatalog();
    const loaded = await reopened.loadTableMetadata(id);
    const current = loaded.metadata.schemas.find(
      (candidate) =>
        candidate['schema-id'] === loaded.metadata['current-schema-id'],
    );
    const score = current.fields.find((field) => field.name === 'score');
    assert.equal(score?.required, false);
    assert.ok(score.id > 2);
    assert.deepEqual(await rowsById(reopened.scan(id)), [
      { id: 1n, label: 'ts', score: null },
      { id: 2n, label: 'dbsql', score: 1.5 },
    ]);
  });

  test('D5 (emulated) history rewritten by an engine UPDATE stays readable',
    async (t) => {
    const catalog = await connectUnityCatalog();
    const id = await temporaryTable(t, catalog);
    const before = await catalog.append(id, [
      { id: 1n, label: 'old' },
      { id: 2n, label: 'old' },
      { id: 3n, label: 'old' },
    ]);
    await unityEngine('update', {
      table: id.name,
      where: { op: 'lte', column: 'id', value: 2n },
      set: { label: 'new' },
    });
    const reopened = await connectUnityCatalog();
    assert.deepEqual(
      (await rowsById(reopened.scan(id))).map((row) => row.label),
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

describe('GCP scenarios against emulated BigLake and BigQuery', {
  skip,
}, () => {
  const ids = {
    type: 'struct',
    'schema-id': 0,
    fields: [{ id: 1, name: 'id', type: 'long', required: true }],
  };

  test('G1 (emulated) the engine reads exact longs we wrote', async (t) => {
    const catalog = await connect();
    const id = await temporaryTable(t, catalog, { schema: ids });
    await catalog.append(id, [{ id: 1n }, { id: exactLong }]);
    assert.deepEqual(engineIds(await engine('scan', { table: id.name })), [
      1n,
      exactLong,
    ]);
  });

  test('G2 (emulated) day partitions filter the same rows for both',
    async (t) => {
    const schema = {
      type: 'struct',
      'schema-id': 0,
      fields: [
        ...ids.fields,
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
    const where = {
      op: 'and',
      predicates: [
        { op: 'gte', column: 'at', value: march1 + day },
        { op: 'lt', column: 'at', value: march1 + 2n * day },
      ],
    };
    const ours = await column(catalog.scan(id, { where }));
    assert.deepEqual(ours, [2n, 5n]);
    assert.deepEqual(
      engineIds(await engine('scan', { table: id.name, where })),
      ours,
    );
  });

  test('G3 (emulated) a column we add reads as null for older rows',
    async (t) => {
    const catalog = await connect();
    const id = await temporaryTable(t, catalog, { schema: ids });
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
    const rows = await engine('scan', { table: id.name });
    rows.sort((left, right) =>
      compareValues(BigInt(left.id), BigInt(right.id)),
    );
    assert.deepEqual(rows, [
      { id: '1', note: null },
      { id: '2', note: 'added' },
    ]);
  });

  test('G4 (emulated) a file over 8 MiB reads back here and in the engine',
    async (t) => {
    const schema = {
      type: 'struct',
      'schema-id': 0,
      fields: [
        ...ids.fields,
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
    const lookup = { op: 'eq', column: 'id', value: 123_456n };
    assert.deepEqual(
      await Array.fromAsync(reopened.scan(id, { where: lookup })),
      [{ id: 123_456n, payload: probe }],
    );
    assert.deepEqual(
      await engine('scan', { table: id.name, where: lookup }),
      [{ id: '123456', payload: probe }],
    );
  });

  test('G5 (emulated) expiry preserves a tagged snapshot',
    async (t) => {
    const catalog = await connect();
    const id = await temporaryTable(t, catalog, { schema: ids });
    const first = await catalog.append(id, [{ id: 1n }]);
    await catalog.append(id, [{ id: 2n }]);
    await catalog.append(id, [{ id: 3n }]);
    const firstSnapshot = first.metadata['current-snapshot-id'];
    await catalog.createRef(id, 'saved', firstSnapshot, 'tag');
    const expired = await catalog.expireSnapshots(id, {
      olderThan: Date.now() + 1000,
      retainLast: 1,
    });
    assert.equal(expired.metadata.refs.saved['snapshot-id'], firstSnapshot);
    assert.deepEqual(
      expired.metadata.snapshots.map(({ 'snapshot-id': snapshotId }) =>
        snapshotId),
      [firstSnapshot, expired.metadata['current-snapshot-id']],
    );
    const reopened = await connect();
    assert.deepEqual(await column(reopened.scan(id, {
      snapshotId: firstSnapshot,
    })), [1n]);
    assert.deepEqual(await column(reopened.scan(id)), [1n, 2n, 3n]);
    assert.equal((await engine('scan', { table: id.name })).length, 3);
  });
});
