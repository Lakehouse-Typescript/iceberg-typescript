import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { LocalTable } from '../../dist/entrypoints/table.js';
import {
  RestCatalog,
  createMetadata,
  parseIcebergJson,
  stringifyIcebergJson,
} from '../../dist/index.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'id', type: 'int', required: true },
    { id: 2, name: 'band', type: 'long', required: false },
  ],
};
const fields = [
  {
    'source-ids': [2, 1],
    'field-id': 1000,
    name: 'sum',
    transform: 'example.pair_sum',
  },
];
const partitionSpec = { 'spec-id': 0, fields };
const sortOrder = {
  'order-id': 1,
  fields: [
    {
      'source-ids': [1, 2],
      transform: 'example.pair_sort',
      direction: 'desc',
      'null-order': 'nulls-last',
    },
  ],
};
const transformResolver = (name, input) => {
  if (name === 'example.pair_sum') {
    assert.deepEqual(input, ['long', 'int']);
    return {
      type: 'long',
      deterministic: true,
      evaluate: (band, id) => band + BigInt(id),
    };
  }
  if (name === 'example.pair_sort') {
    assert.deepEqual(input, ['int', 'long']);
    return {
      type: 'long',
      deterministic: true,
      evaluate: (id, band) => BigInt(id) * 100n + band,
    };
  }
};
const transforms = { transformResolver };
const rows = [
  { id: 1, band: 3n },
  { id: 3, band: 1n },
  { id: 2, band: 4n },
  { id: 4, band: null },
];

test('writes unsorted files when the default sort transform is unavailable',
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), 'iceberg-unsorted-append-'));
    t.after(() => rm(root, { recursive: true, force: true }));
    const cases = [{}, { transformResolver: () => undefined }];
    for (const [index, options] of cases.entries()) {
      const directory = join(root, String(index));
      await LocalTable.create(directory, schema, {
        formatVersion: 3, sortOrder, ...transforms,
      });
      const active = await LocalTable.open(directory);
      const result = await active.append(rows, options);
      const [task] = await result.planFiles();
      assert.equal(task.file.sortOrderId, 0);
      assert.deepEqual(
        (await Array.fromAsync(result.scan())).map((row) => row.id),
        rows.map((row) => row.id),
      );
    }
    const active = await LocalTable.open(join(root, '0'));
    await assert.rejects(
      active.append(rows, { sortedInput: true }),
      /Unsupported partition or sort transform/,
    );
    const sortedTable = await active.append(rows, transforms);
    const tasks = await sortedTable.planFiles();
    assert.equal(tasks.filter(({ file }) => file.sortOrderId === 1).length, 1);
  },
);

test('built-in transforms retain their single-source arity', () => {
  assert.throws(
    () =>
      createMetadata('file:/unused', schema, {
        formatVersion: 3,
        partitionSpec: {
          'spec-id': 0,
          fields: [{ ...fields[0], transform: 'bucket[4]' }],
        },
      }),
    /accepts one source ID/,
  );
  assert.throws(
    () =>
      createMetadata('file:/unused', schema, {
        formatVersion: 4,
        sortOrder: {
          ...sortOrder,
          fields: [{ ...sortOrder.fields[0], transform: 'identity' }],
        },
      }),
    /accepts one source ID/,
  );
});

for (const formatVersion of [3, 4]) {
  test(`binds registered multi-column transforms on v${formatVersion} writes`,
    async (t) => {
    const root = await mkdtemp(join(tmpdir(), 'iceberg-transform-runtime-'));
    t.after(() => rm(root, { recursive: true, force: true }));
    const base = await LocalTable.create(root, schema, {
      formatVersion,
      partitionSpec,
      sortOrder,
      ...transforms,
      properties: { 'write.metadata.metrics.default': 'none' },
    });
    await assert.rejects(base.append(rows), /Unsupported.*example.pair_sum/);
    await assert.rejects(
      base.append(rows, { ...transforms, sortedInput: true }),
      /do not follow.*sort order/,
    );
    let table = await base.append(rows, transforms);
    assert.deepEqual(table.metadata['partition-specs'][0].fields[0], fields[0]);
    assert.deepEqual(table.metadata['sort-orders'].at(-1), sortOrder);
    const planned = await table.planFiles({
      where: { op: 'eq', column: 'id', value: 1 },
    });
    assert.deepEqual(planned.map((task) => task.file.partition.sum).sort(), [
      4n,
      6n,
      null,
    ]);
    const samePartition = planned.find(
      (task) => task.file.partition.sum === 4n,
    );
    assert.equal(samePartition.file.sortOrderId, 1);
    const unfiltered = await Array.fromAsync(table.scan());
    assert.deepEqual(
      unfiltered
        .filter((row) => row.id === 1 || row.id === 3)
        .map((row) => row.id),
      [3, 1],
    );
    assert.deepEqual(
      await Array.fromAsync(
        table.scan({ where: { op: 'eq', column: 'id', value: 1 } }),
      ),
      [rows[0]],
    );
    assert.deepEqual(
      (await table.describeDataFile(samePartition.file.path, transforms))
        .partition,
      { sum: 4n },
    );

    await assert.rejects(
      table.deletePositions([{ path: samePartition.file.path, position: 0n }]),
      /unknown partition transform/,
    );
    table = await table.deletePositions(
      [{ path: samePartition.file.path, position: 0n }],
      transforms,
    );
    assert.deepEqual(
      (await Array.fromAsync(table.scan())).map((row) => row.id).sort(),
      [1, 2, 4],
    );
    table = await table.rewriteManifests();
    assert.deepEqual(
      (await Array.fromAsync(table.scan())).map((row) => row.id).sort(),
      [1, 2, 4],
    );
    table = await table.replacePartitions([{ id: 6, band: 0n }], transforms);
    assert.deepEqual(
      (await Array.fromAsync(table.scan())).map((row) => row.id).sort(),
      [1, 4, 6],
    );
    if (formatVersion === 3) {
      table = await table.deleteEqual(['id'], [{ id: 6, band: 0n }], {
        ...transforms,
        partitionSpec: 'current',
      });
      assert.deepEqual(
        (await Array.fromAsync(table.scan())).map((row) => row.id).sort(),
        [1, 4],
      );
    }
    const evolved = await table.updatePartitionSpec(
      [{ ...fields[0], name: 'renamed_sum' }],
      transforms,
    );
    const order = await evolved.updateSortOrder(
      [{ ...sortOrder.fields[0], direction: 'asc' }],
      transforms,
    );
    const written = await order.append([{ id: 5, band: 5n }], transforms);
    assert.ok(
      (await written.planFiles()).some(
        (task) => task.file.partition.renamed_sum === 10n,
      ),
    );
  });
}

test(
  'REST sends transform names and ordered IDs while the local writer uses an explicit resolver',
  async () => {
    const location = 'memory://warehouse/table';
    let metadata = createMetadata(location, schema, {
      formatVersion: 3,
      partitionSpec,
      sortOrder,
      ...transforms,
    });
    const bytes = new Map();
    const catalog = await RestCatalog.connect('http://catalog.invalid', {
      fileIO: () => ({
        async read(path) {
          assert.ok(bytes.has(path), path);
          return bytes.get(path);
        },
        async write(path, body) {
          bytes.set(path, body);
        },
        async delete(path) {
          bytes.delete(path);
        },
      }),
      async fetch(url, request) {
        if (url.pathname === '/v1/config') {
          return new Response('{}');
        }
        if (request.method === 'POST' &&
          url.pathname === '/v1/namespaces/ns/tables') {
          const body = parseIcebergJson(request.body);
          assert.deepEqual(body['partition-spec'], partitionSpec);
          assert.deepEqual(body['write-order'], sortOrder);
        } else if (request.method === 'POST') {
          const { updates } = parseIcebergJson(request.body);
          const added = updates.find(
            (update) => update.action === 'add-snapshot',
          ).snapshot;
          metadata = {
            ...metadata,
            snapshots: [...metadata.snapshots, added],
            'current-snapshot-id': added['snapshot-id'],
            'last-sequence-number': added['sequence-number'],
            'next-row-id':
              BigInt(added['first-row-id']) + BigInt(added['added-rows']),
            refs: {
              main: { type: 'branch', 'snapshot-id': added['snapshot-id'] },
            },
          };
        }
        return new Response(
          stringifyIcebergJson({
            metadata,
            'metadata-location': location + '/metadata/v1.json',
          }),
        );
      },
    });
    const id = { namespace: ['ns'], name: 'events' };
    await catalog.createTable(id, {
      schema,
      formatVersion: 3,
      partitionSpec,
      sortOrder,
      ...transforms,
    });
    const written = await catalog.append(id, rows, transforms);
    assert.deepEqual(
      written.metadata['partition-specs'][0].fields[0]['source-ids'],
      [2, 1],
    );
    assert.deepEqual(
      (await Array.fromAsync(catalog.scan(id))).map((row) => row.id).sort(),
      [1, 2, 3, 4],
    );
  },
);
