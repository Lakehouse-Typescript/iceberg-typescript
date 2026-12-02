import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { IcebergTable } from '../../dist/index.js';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { localFileIO } from '../../dist/entrypoints/storage.js';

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
