import { scanRestArrow } from 'iceberg-typescript/arrow';
import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { pathToFileURL } from 'node:url';
import { LocalTable } from 'iceberg-typescript/table';
import {
  RestCatalog,
  createMetadata,
  parseIcebergJson,
  stringifyIcebergJson,
} from 'iceberg-typescript';
import { encodeParquet } from 'iceberg-typescript/parquet';
import { encodeRows } from 'iceberg-typescript/avro';
import { localFileIO } from 'iceberg-typescript/storage';
import { scanTaskReader } from '../../dist/catalog/rest/scan/index.js';

test('REST scan skips a deletion vector from another partition', () => {
  const schema = {
    type: 'struct',
    'schema-id': 0,
    fields: [
      { id: 1, name: 'id', type: 'long', required: true },
      { id: 2, name: 'p', type: 'int', required: true },
    ],
  };
  const partitionSpec = {
    'spec-id': 0,
    fields: [{
      'source-id': 2,
      'field-id': 1000,
      name: 'p',
      transform: 'identity',
    }],
  };
  const metadata = createMetadata('memory://historic/table', schema, {
    formatVersion: 3,
    partitionSpec,
  });
  const dataPath = 'memory://historic/table/data.parquet';
  const dataFile = {
    'file-path': dataPath,
    'file-format': 'parquet',
    content: 'data',
    'record-count': 1,
    'file-size-in-bytes': 64,
    'spec-id': 0,
    partition: [1],
    'data-sequence-number': 3,
  };
  const vector = {
    ...dataFile,
    'file-path': 'memory://historic/table/deletes.puffin',
    'file-format': 'puffin',
    content: 'position-deletes',
    'record-count': 1,
    'referenced-data-file': dataPath,
    'content-offset': 4,
    'content-size-in-bytes': 32,
    partition: [2],
    'data-sequence-number': 2,
  };
  const [task] = scanTaskReader(metadata, schema)({
    'delete-files': [vector],
    'file-scan-tasks': [{
      'data-file': dataFile,
      'delete-file-references': [0],
    }],
  });
  assert.deepEqual(task.deletes, []);
});

test(
  'REST _partition scans recover types from retained manifest layouts with table credentials',
  async (t) => {
    const root = await mkdtemp(
      join(tmpdir(), 'iceberg-rest-historic-partition-'),
    );
    t.after(() => rm(root, { recursive: true, force: true }));
    const idField = { id: 1, name: 'id', type: 'long', required: true };
    const dateField = { id: 2, name: 'old_day', type: 'date', required: true };
    const schema = {
      type: 'struct',
      'schema-id': 0,
      fields: [idField, dateField],
    };
    const partitionSpec = {
      'spec-id': 0,
      fields: [
        {
          'source-id': 2,
          'field-id': 1000,
          name: 'by_day',
          transform: 'identity',
        },
        {
          'source-id': 1,
          'field-id': 1001,
          name: 'by_id',
          transform: 'identity',
        },
      ],
    };
    let table = await LocalTable.create(root, schema, {
      formatVersion: 2,
      partitionSpec,
    });
    table = await table.append(
      [
        { id: 1n, old_day: -1 },
        { id: 2n, old_day: 3 },
      ],
      { format: 'avro' },
    );
    table = await table.updatePartitionSpec([]);
    table = await table.updateSchema({ ...schema, fields: [idField] });
    table = await table.append([{ id: 3n }], { format: 'avro' });
    table = await table.expireSnapshots({ olderThan: Date.now() + 1000 });
    const tasks = await table.planFiles();
    const metadata = structuredClone(table.metadata);
    assert.equal(metadata.snapshots.length, 1);
    metadata.schemas = metadata.schemas.filter(
      (item) => item['schema-id'] === metadata['current-schema-id'],
    );
    const dataPaths = new Set(tasks.map((task) => task.file.path));
    const wireTasks = tasks.map(({ file, specId }) => ({
      'data-file': {
        'spec-id': specId,
        'file-path': file.path,
        'file-format': 'avro',
        content: 'data',
        'record-count': file.recordCount,
        'file-size-in-bytes': file.fileSize,
        partition:
          specId === 0
            ? [
                file.partition.by_day === -1 ? '1969-12-31' : '1970-01-04',
                file.partition.by_id,
              ]
            : [],
      },
    }));
    const identifier = { namespace: ['ns'], name: 'historic' };
    const tablePath = '/v1/namespaces/ns/tables/historic';
    const credential = (bearer) => ({
      prefix: metadata.location,
      config: { bearer },
    });
    const respond = (body) => new Response(stringifyIcebergJson(body));
    const reads = [];
    let serverPlans = 0;
    let fileBindings = 0;
    let requireServer = false;
    let restricted = false;
    let malformedPlan = false;
    const catalog = await RestCatalog.connect('https://catalog.invalid', {
      token: 'catalog-token',
      async fileIO(response, context) {
        fileBindings++;
        const bearer = response.storageCredentials[0].config.bearer;
        assert.deepEqual(await context.loadCredentials(), [credential(bearer)]);
        return {
          async read(path) {
            if (bearer === 'plan-storage') {
              assert.ok(
                dataPaths.has(path),
                'plan credentials only cover planned data',
              );
            }
            reads.push({ bearer, path });
            return localFileIO.read(path);
          },
        };
      },
      async fetch(url, request) {
        const path = url.pathname;
        if (path === '/v1/config') {
          return respond({
            endpoints: [
              'POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan',
            ],
          });
        }
        assert.equal(
          request.headers.get('authorization'),
          path === tablePath ? 'Bearer catalog-token' : 'Bearer table-token',
        );
        if (path === tablePath) {
          return respond({
            metadata,
            'metadata-location': table.metadataLocation,
            config: {
              token: 'table-token',
              ...(requireServer && { 'scan-planning-mode': 'server' }),
            },
            'storage-credentials': [credential('table-storage')],
            ...(restricted && {
              'read-restrictions': {
                'required-row-filter': {
                  type: 'not-null',
                  child: { type: 'reference', id: 1 },
                },
              },
            }),
          });
        }
        if (path === tablePath + '/credentials') {
          const planId = url.searchParams.get('planId');
          if (planId !== null) {
            assert.equal(planId, 'historic-plan');
          }
          return respond({
            'storage-credentials': [
              credential(planId === null ? 'table-storage' : 'plan-storage'),
            ],
          });
        }
        assert.equal(path, tablePath + '/plan');
        assert.equal(request.method, 'POST');
        serverPlans++;
        if (malformedPlan) {
          return new Response('{"status":"completed","file-scan-tasks":[');
        }
        return respond({
          status: 'completed',
          'plan-id': 'historic-plan',
          'file-scan-tasks': wireTasks,
          'storage-credentials': [credential('plan-storage')],
        });
      },
    });

    const ordinary = await Array.fromAsync(
      catalog.scan(identifier, { columns: ['id'] }),
    );
    assert.deepEqual(ordinary.map((row) => Number(row.id)).sort(), [1, 2, 3]);
    assert.equal(serverPlans, 1);
    assert.ok(
      reads.length > 0 &&
        reads.every(
          (read) => read.bearer === 'plan-storage' && dataPaths.has(read.path),
        ),
    );
    const plan = await catalog.planTableScan(identifier);
    const historical = plan.tasks.find(
      (task) => task.file.partition.by_day === '1969-12-31',
    );
    assert.equal(historical.file.partition.by_id, 1n);

    reads.length = 0;
    const partition = ['_partition', 'by_day'];
    const where = { op: 'eq', column: partition, value: -1 };
    const selection = { columns: ['id', partition], where };
    const match = [{ id: 1n, _partition: { by_day: -1 } }];
    assert.deepEqual(
      await Array.fromAsync(catalog.scan(identifier, selection)),
      match,
    );
    assert.deepEqual(
      (
        await Array.fromAsync(catalog.scanRowBatches(identifier, selection))
      ).flat(),
      match,
    );
    const [columns] = await Array.fromAsync(
      catalog.scanColumns(identifier, selection),
    );
    assert.deepEqual(columns.columns._partition, [{ by_day: -1 }]);
    const [arrow] = await Array.fromAsync(
      scanRestArrow(catalog, identifier, selection),
    );
    assert.equal(
      arrow.getChild('_partition').getChild('by_day').get(0),
      -86_400_000,
    );
    const [ordinaryArrow] = await Array.fromAsync(
      scanRestArrow(catalog, identifier, { where }),
    );
    assert.deepEqual(
      ordinaryArrow.schema.fields.map((field) => field.name),
      ['id'],
    );
    assert.equal(ordinaryArrow.getChild('id').get(0), 1n);
    assert.equal(await catalog.countRows(identifier, { where }), 1n);
    assert.ok(
      reads.some((read) => !dataPaths.has(read.path)) &&
        reads.every((read) => read.bearer === 'table-storage'),
    );
    assert.equal(serverPlans, 2);

    const bindingsBefore = fileBindings;
    await assert.rejects(
      Array.fromAsync(
        catalog.scan(identifier, { ...selection, planning: 'server' }),
      ),
      /cannot recover historical _partition/,
    );
    requireServer = true;
    await assert.rejects(
      Array.fromAsync(catalog.scan(identifier, selection)),
      /cannot recover historical _partition/,
    );
    requireServer = false;
    restricted = true;
    await assert.rejects(
      Array.fromAsync(catalog.scan(identifier, selection)),
      /cannot recover historical _partition/,
    );
    assert.equal(fileBindings, bindingsBefore);
    assert.equal(serverPlans, 2);

    restricted = false;
    malformedPlan = true;
    reads.length = 0;
    assert.deepEqual(
      await Array.fromAsync(
        catalog.scan(identifier, {
          columns: ['id'],
          where: { op: 'gte', column: 'id', value: 2n },
        }),
      ).then((rows) => rows.toSorted((a, b) => Number(a.id - b.id))),
      [{ id: 2n }, { id: 3n }],
    );
    assert.ok(
      reads.some((read) => !dataPaths.has(read.path)) &&
        reads.every((read) => read.bearer === 'table-storage'),
    );
    assert.equal(fileBindings, bindingsBefore + 1);
    const malformed = /REST catalog returned invalid JSON/;
    await assert.rejects(
      Array.fromAsync(catalog.scan(identifier, { planning: 'server' })),
      malformed,
    );
    requireServer = true;
    await assert.rejects(Array.fromAsync(catalog.scan(identifier)), malformed);
    requireServer = false;
    restricted = true;
    await assert.rejects(Array.fromAsync(catalog.scan(identifier)), malformed);
    assert.equal(fileBindings, bindingsBefore + 1);
    assert.equal(serverPlans, 6);
  },
);

test(
  'server scan tasks preserve promoted partition values when only an older source schema survives',
  () => {
    const id = { id: 1, name: 'id', type: 'long', required: true };
    const shard = { id: 2, name: 'shard', type: 'int', required: true };
    const before = { type: 'struct', 'schema-id': 0, fields: [id, shard] };
    const current = { ...before, 'schema-id': 2, fields: [id] };
    const partitionSpec = {
      'spec-id': 0,
      fields: [
        {
          'source-id': 2,
          'field-id': 1000,
          name: 'shard',
          transform: 'identity',
        },
        {
          'source-id': 2,
          'field-id': 1001,
          name: 'bucket',
          transform: 'bucket[4]',
        },
      ],
    };
    const metadata = {
      ...createMetadata('memory://historic/table', before, {
        formatVersion: 2,
        partitionSpec,
      }),
      'current-schema-id': 2,
      schemas: [before, current],
    };
    const [task] = scanTaskReader(
      metadata,
      current,
    )({
      'file-scan-tasks': [
        {
          'data-file': {
            'spec-id': 0,
            'file-path': 'memory://historic/table/old.avro',
            'file-format': 'avro',
            content: 'data',
            'record-count': 1,
            'file-size-in-bytes': 64,
            partition: [3_000_000_000, 3],
          },
        },
      ],
    });
    assert.deepEqual(task.file.partition, { shard: 3_000_000_000, bucket: 3 });
  },
);

test(
  'server scan recovers dropped nested equality keys using only plan-scoped files',
  async (t) => {
    const root = await mkdtemp(
      join(tmpdir(), 'iceberg-rest-historical-equality-'),
    );
    t.after(() => rm(root, { recursive: true, force: true }));
    const location = pathToFileURL(root).href;
    const identifier = { namespace: ['ns'], name: 'equality' };
    const tablePath = '/v1/namespaces/ns/tables/equality';
    const snapshotId = 9_007_199_254_740_993n;
    const id = { id: 1, name: 'id', type: 'long', required: true };
    const schema = (fields, schemaId) => ({
      type: 'struct',
      'schema-id': schemaId,
      fields,
    });
    const nested = (name, leaf, type) => ({
      id: 2,
      name,
      required: false,
      type: {
        type: 'struct',
        fields: [{ id: 3, name: leaf, type, required: true }],
      },
    });
    const allowed = new Set();
    const write = async (name, format, schema, rows, sequence, equalityIds) => {
      const path = `${location}/${name}.${format}`;
      const bytes =
        format === 'parquet'
          ? encodeParquet(schema, rows)
          : encodeRows(schema, rows);
      await localFileIO.write(path, bytes);
      allowed.add(path);
      return {
        'file-path': path,
        'file-format': format,
        'spec-id': 0,
        partition: [],
        'record-count': rows.length,
        'file-size-in-bytes': bytes.length,
        'data-sequence-number': sequence,
        content: equalityIds ? 'equality-deletes' : 'data',
        ...(equalityIds && { 'equality-ids': equalityIds }),
      };
    };
    const older = await write(
      'older',
      'avro',
      schema([id], 0),
      [{ id: 4n }],
      1,
    );
    const data = await write(
      'data',
      'parquet',
      schema([id, nested('detail', 'code', 'int')], 1),
      [
        { id: 1n, detail: { code: 7 } },
        { id: 2n, detail: { code: 9 } },
        { id: 3n, detail: null },
      ],
      2,
    );
    const deletion = await write(
      'keys',
      'avro',
      schema([nested('renamed', 'wide', 'long')], 2),
      [{ renamed: { wide: 7n } }, { renamed: null }],
      3,
      [3],
    );
    const current = schema([id], 3);
    const metadata = {
      ...createMetadata(location, current, { formatVersion: 2 }),
      'current-schema-id': 3,
      schemas: [current],
      'last-column-id': 3,
      'last-sequence-number': 3,
      'current-snapshot-id': snapshotId,
      snapshots: [
        {
          'snapshot-id': snapshotId,
          'sequence-number': 3,
          'timestamp-ms': 1,
          'schema-id': 3,
          'manifest-list': `${location}/metadata/snap.avro`,
          summary: { operation: 'delete' },
        },
      ],
      refs: { main: { type: 'branch', 'snapshot-id': snapshotId } },
    };
    const credentials = [
      { prefix: location, config: { bearer: 'plan-storage' } },
    ];
    const reads = new Set();
    const respond = (body) => new Response(stringifyIcebergJson(body));
    let plans = 0;
    const catalog = await RestCatalog.connect('https://catalog.invalid', {
      token: 'catalog-token',
      async fileIO(table, context) {
        assert.deepEqual(table.storageCredentials, credentials);
        assert.deepEqual(await context.loadCredentials(), credentials);
        return {
          async read(path) {
            assert.ok(allowed.has(path), `The plan did not authorize ${path}`);
            reads.add(path);
            return localFileIO.read(path);
          },
        };
      },
      async fetch(url, request) {
        const path = url.pathname;
        if (path === '/v1/config') {
          return respond({
            endpoints: [
              'POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan',
            ],
          });
        }
        assert.equal(
          request.headers.get('authorization'),
          path === tablePath ? 'Bearer catalog-token' : 'Bearer table-token',
        );
        if (path === tablePath) {
          return respond({
            metadata,
            'metadata-location': `${location}/metadata/current.json`,
            config: { token: 'table-token', 'scan-planning-mode': 'server' },
          });
        }
        if (path === tablePath + '/credentials') {
          assert.equal(url.searchParams.get('planId'), 'scoped-equality');
          return respond({ 'storage-credentials': credentials });
        }
        assert.equal(path, tablePath + '/plan');
        assert.equal(request.method, 'POST');
        assert.deepEqual(parseIcebergJson(request.body).select, ['id']);
        plans++;
        return respond({
          status: 'completed',
          'plan-id': 'scoped-equality',
          'delete-files': [deletion],
          'file-scan-tasks': [older, data].map((file) => ({
            'data-file': file,
            'delete-file-references': [0],
          })),
          'storage-credentials': credentials,
        });
      },
    });
    assert.deepEqual(
      await Array.fromAsync(catalog.scan(identifier, { columns: ['id'] })),
      [{ id: 2n }],
    );
    assert.equal(plans, 1);
    assert.deepEqual(reads, allowed);
  },
);
