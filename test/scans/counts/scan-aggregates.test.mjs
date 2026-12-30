import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { IcebergTable } from '../../../dist/index.js';
import { LocalTable } from '../../../dist/entrypoints/table.js';
import { localFileIO } from '../../../dist/entrypoints/storage.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'id', type: 'long', required: true },
    { id: 2, name: 'label', type: 'string', required: false },
    {
      id: 3,
      name: 'info',
      required: false,
      type: {
        type: 'struct',
        fields: [{ id: 4, name: 'code', type: 'int', required: true }],
      },
    },
  ],
};

test(
  'calculates exact counts and singleton extrema using manifests and identity partitions',
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), 'iceberg-aggregates-'));
    t.after(() => rm(root, { force: true, recursive: true }));
    let table = await LocalTable.create(root, schema, {
      partitionSpec: {
        'spec-id': 0,
        fields: [
          {
            'field-id': 1000,
            'source-id': 2,
            name: 'label',
            transform: 'identity',
          },
        ],
      },
    });
    table = await table.append(
      [
        { id: 4n, label: 'west', info: null },
        { id: 4n, label: null, info: null },
      ],
      { format: 'avro' },
    );
    const metadataOnly = await IcebergTable.fromMetadata(
      table.metadataLocation,
      {
        async read(location) {
          assert.ok(
            location.includes('/metadata/'),
            'data file opened for a metadata aggregate',
          );
          return localFileIO.read(location);
        },
      },
    );
    assert.deepEqual(
      await metadataOnly.aggregate([
        { op: 'count' },
        { op: 'count', column: 'label' },
        { op: 'count-null', column: 'label' },
        { op: 'min', column: 'id' },
        { op: 'max', column: 'label' },
      ]),
      [2n, 1n, 1n, 4n, 'west'],
    );
    assert.deepEqual(
      await metadataOnly.aggregate(
        [{ op: 'max', column: 'id' }, { op: 'count' }],
        { where: { op: 'eq', column: 'label', value: 'missing' } },
      ),
      [null, 0n],
    );
    await assert.rejects(
      metadataOnly.aggregate([{ op: 'count', column: 'unknown' }]),
      /Unknown aggregate column/,
    );
  },
);

test(
  'scans visible rows for loose bounds, optional structs, filters and equality deletes',
  async (t) => {
    const root = await mkdtemp(
      join(tmpdir(), 'iceberg-aggregate-row-fallback-'),
    );
    t.after(() => rm(root, { force: true, recursive: true }));
    let table = await LocalTable.create(root, schema, {
      formatVersion: 2,
      properties: { 'write.metadata.metrics.default': 'truncate(1)' },
    });
    table = await table.append([
      { id: 1n, label: 'aardvark', info: null },
      { id: 2n, label: 'avocado', info: { code: 5 } },
      { id: 3n, label: null, info: { code: 3 } },
    ]);
    const requests = [
      { op: 'min', column: 'label' },
      { op: 'max', column: 'label' },
      { op: 'count-null', column: ['info', 'code'] },
      { op: 'count', column: 'info' },
      { op: 'min', column: 'id' },
      { op: 'count' },
    ];
    assert.deepEqual(await table.aggregate(requests), [
      'aardvark',
      'avocado',
      1n,
      2n,
      1n,
      3n,
    ]);
    const snapshotId = table.metadata['current-snapshot-id'];
    table = await table.deleteEqual(['id'], [{ id: 1n }]);
    assert.deepEqual(await table.aggregate(requests), [
      'avocado',
      'avocado',
      0n,
      2n,
      2n,
      2n,
    ]);
    assert.deepEqual(
      await table.aggregate(requests, { filter: (row) => row.id === 3n }),
      [null, null, 0n, 1n, 3n, 1n],
    );
    assert.deepEqual(
      await table.aggregate(requests, {
        snapshotId,
        where: { op: 'gte', column: 'id', value: 2n },
      }),
      ['avocado', 'avocado', 0n, 2n, 2n, 2n],
    );
  },
);

test('aggregates support scan metadata predicates, including deleted rows', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-aggregate-metadata-'));
  t.after(() => rm(root, { force: true, recursive: true }));
  let table = await LocalTable.create(root, schema, { formatVersion: 3 });
  table = await table.append([
    { id: 10n, label: 'first', info: null },
    { id: 20n, label: 'deleted', info: null },
    { id: 30n, label: 'last', info: null },
  ]);
  const [{ file }] = await table.planFiles();
  table = await table.deletePositions([{ path: file.path, position: 1n }]);

  const positionFilter = {
    where: { op: 'gte', column: '_pos', value: 1n },
  };
  assert.equal(await table.countRows(positionFilter), 1n);
  assert.deepEqual(
    await table.aggregate([
      { op: 'count' },
      { op: 'min', column: 'id' },
      { op: 'max', column: 'id' },
    ], positionFilter),
    [1n, 30n, 30n],
  );

  const deletedFilter = {
    where: { op: 'eq', column: '_deleted', value: true },
  };
  assert.equal(await table.countRows(deletedFilter), 1n);
  assert.deepEqual(
    await table.aggregate([
      { op: 'count' },
      { op: 'min', column: 'id' },
      { op: 'max', column: 'id' },
    ], deletedFilter),
    [1n, 20n, 20n],
  );
});

test('handles empty snapshots, count fast paths, and invalid aggregate requests', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-aggregate-empty-'));
  t.after(() => rm(root, { force: true, recursive: true }));
  let table = await LocalTable.create(root, schema);

  assert.deepEqual(
    await table.aggregate([
      { op: 'count' },
      { op: 'count', column: 'id' },
      { op: 'min', column: 'id' },
      { op: 'max', column: 'id' },
    ]),
    [0n, 0n, null, null],
  );
  await assert.rejects(
    table.aggregate([{ op: 'sum' }]),
    /Unknown scan aggregate/,
  );
  await assert.rejects(
    table.aggregate([{ op: 'min', column: 'info' }]),
    /Cannot aggregate info with min/,
  );
  await assert.rejects(
    table.aggregate([{ op: 'max', column: 'info' }]),
    /Cannot aggregate info with max/,
  );
  await assert.rejects(
    table.aggregate([{ op: 'count-null' }]),
    /Unknown aggregate column/,
  );

  table = await table.append([
    { id: 1n, label: 'a', info: null },
    { id: 2n, label: 'b', info: null },
  ]);
  assert.deepEqual(
    await table.aggregate([{ op: 'count' }, { op: 'count' }]),
    [2n, 2n],
  );
  assert.deepEqual(
    await table.aggregate([{ op: 'count' }], {
      where: { op: 'eq', column: '_deleted', value: false },
    }),
    [2n],
  );
  await assert.rejects(
    table.aggregate([{ op: 'count' }], { fileConcurrency: 0 }),
    /fileConcurrency/,
  );
  const controller = new AbortController();
  controller.abort();
  await assert.rejects(
    table.aggregate([{ op: 'count' }], { signal: controller.signal }),
    { name: 'AbortError' },
  );
});

test('returns copied binary extrema from visible rows', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-aggregate-binary-'));
  t.after(() => rm(root, { force: true, recursive: true }));
  const binarySchema = {
    type: 'struct',
    'schema-id': 0,
    fields: [{ id: 1, name: 'payload', type: 'binary', required: true }],
  };
  let table = await LocalTable.create(root, binarySchema, { formatVersion: 3 });
  table = await table.append(
    [
      { payload: Buffer.from([1, 2]) },
      { payload: Buffer.from([1, 3]) },
    ],
    { format: 'avro' },
  );

  const [lower, upper] = await table.aggregate([
    { op: 'min', column: 'payload' },
    { op: 'max', column: 'payload' },
  ]);
  assert.ok(lower instanceof Uint8Array);
  assert.ok(upper instanceof Uint8Array);
  assert.deepEqual(Array.from(lower), [1, 2]);
  assert.deepEqual(Array.from(upper), [1, 3]);
  assert.deepEqual(
    await table.aggregate([{ op: 'min', column: 'payload' }], {
      where: { op: 'gte', column: '_pos', value: 0n },
      readLimits: { inFlightReadBytes: 1_000_000 },
    }).then(([value]) => Array.from(value)),
    [1, 2],
  );
});

test('aggregates floating NaNs and scans when extrema bounds are absent', async (t) => {
  const floatSchema = {
    type: 'struct',
    'schema-id': 0,
    fields: [{ id: 1, name: 'measurement', type: 'double', required: false }],
  };
  const nanRoot = await mkdtemp(join(tmpdir(), 'iceberg-aggregate-nan-'));
  t.after(() => rm(nanRoot, { force: true, recursive: true }));
  let table = await LocalTable.create(nanRoot, floatSchema);
  table = await table.append([
    { measurement: 1.5 },
    { measurement: NaN },
    { measurement: null },
  ]);
  const [count, nonNull, nulls, min, max] = await table.aggregate([
    { op: 'count' },
    { op: 'count', column: 'measurement' },
    { op: 'count-null', column: 'measurement' },
    { op: 'min', column: 'measurement' },
    { op: 'max', column: 'measurement' },
  ]);
  assert.deepEqual([count, nonNull, nulls, min], [3n, 2n, 1n, 1.5]);
  assert.ok(Number.isNaN(max));

  const countsRoot = await mkdtemp(
    join(tmpdir(), 'iceberg-aggregate-no-bounds-'),
  );
  t.after(() => rm(countsRoot, { force: true, recursive: true }));
  table = await LocalTable.create(countsRoot, floatSchema, {
    properties: { 'write.metadata.metrics.default': 'counts' },
  });
  table = await table.append([
    { measurement: 2.5 },
    { measurement: 1.5 },
    { measurement: null },
  ]);
  assert.deepEqual(
    await table.aggregate([
      { op: 'count' },
      { op: 'count-null', column: 'measurement' },
      { op: 'min', column: 'measurement' },
      { op: 'max', column: 'measurement' },
    ]),
    [3n, 1n, 1.5, 2.5],
  );
});

test('combines repeated decimal and UUID requests across column batches', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-aggregate-keys-'));
  t.after(() => rm(root, { force: true, recursive: true }));
  const table = await LocalTable.create(root, {
    type: 'struct',
    'schema-id': 0,
    fields: [
      { id: 1, name: 'amount', type: 'decimal(38,2)', required: false },
      { id: 2, name: 'key', type: 'uuid', required: false },
    ],
  }, {
    properties: { 'write.metadata.metrics.default': 'counts' },
  });
  const low = '7fffffff-ffff-ffff-ffff-ffffffffffff';
  const high = '80000000-0000-0000-0000-000000000000';
  const rows = Array(16_383).fill({ amount: null, key: null });
  rows.unshift({ amount: '9007199254740992.01', key: high });
  rows.push(
    { amount: '-100.00', key: low.toUpperCase() },
    { amount: '9007199254740992.02', key: null },
  );
  const data = await table.append(rows);
  assert.deepEqual(await data.aggregate([
    { op: 'count', column: 'AMOUNT' },
    { op: 'min', column: 'key' },
    { op: 'count-null', column: 'KEY' },
    { op: 'max', column: 'amount' },
    { op: 'max', column: 'key' },
    { op: 'min', column: ['amount'] },
    { op: 'count' },
    { op: 'max', column: ['AMOUNT'] },
    { op: 'count' },
  ], { caseSensitive: false }), [
    3n, low, 16_384n, '9007199254740992.02', high, '-100.00',
    16_386n, '9007199254740992.02', 16_386n,
  ]);
});

test('keeps nested nulls, signed zeros and NaNs in grouped aggregates', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-aggregate-nested-'));
  t.after(() => rm(root, { force: true, recursive: true }));
  const table = await LocalTable.create(root, {
    type: 'struct', 'schema-id': 0, fields: [{
      id: 1, name: 'info', required: false, type: {
        type: 'struct', fields: [
          { id: 2, name: 'x', required: false, type: 'double' },
          { id: 3, name: 'y', required: false, type: 'double' },
        ],
      },
    }],
  });
  const data = await table.append([
    { info: { x: 0, y: NaN } },
    { info: null },
    { info: { x: -0, y: 1 } },
    { info: { x: null, y: null } },
  ]);
  assert.deepEqual(await data.aggregate([
    { op: 'count-null', column: 'info.x' },
    { op: 'min', column: ['info', 'x'] },
    { op: 'max', column: 'info.x' },
    { op: 'count', column: 'info' },
    { op: 'count', column: 'info.y' },
    { op: 'min', column: 'info.y' },
    { op: 'max', column: 'info.y' },
  ]), [2n, -0, 0, 3n, 2n, 1, NaN]);
});
