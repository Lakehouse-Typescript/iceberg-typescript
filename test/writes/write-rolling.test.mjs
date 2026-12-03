import assert from 'node:assert/strict';
import { readdir } from 'node:fs/promises';
import { join } from 'node:path';
import { test } from 'node:test';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { localFileIO } from '../../dist/entrypoints/storage.js';
import { dataFileAppender } from '../../dist/write/data-files/appender.js';
import { fileMetricsWriter } from '../../dist/metrics/index.js';
import {
  directory,
  partitionSpec,
  partitionedSchema,
  rows,
  schema,
} from './write-rolling-fixture.mjs';

const sortOrder = {
  'order-id': 1,
  fields: [
    {
      'source-id': 1,
      transform: 'identity',
      direction: 'asc',
      'null-order': 'nulls-last',
    },
  ],
};

test('writes and verifies v2 UUID sort order using Java signed halves',
  async (t) => {
    const shape = {
      ...schema,
      fields: [{ id: 1, name: 'id', type: 'uuid', required: false }],
    };
    const table = await LocalTable.create(await directory(t), shape, {
      formatVersion: 2, sortOrder,
    });
    const ordered = [
      '80000000-0000-4000-0000-000000000000',
      '00000000-0000-4000-8000-000000000000',
      '00000000-0000-4000-0000-000000000000',
      '7fffffff-0000-4000-0000-000000000000',
      null,
    ].map((id) => ({ id }));
    await assert.rejects(
      table.append([ordered[2], ordered[1]], { sortedInput: true }),
      /Input rows do not follow the table sort order/,
    );
    await assert.rejects(
      table.append([ordered[3], ordered[0]], { sortedInput: true }),
      /Input rows do not follow the table sort order/,
    );
    const sorted = await table.append(ordered, { sortedInput: true });
    assert.deepEqual(await Array.fromAsync(sorted.scan()), ordered);
    const appended = await sorted.append(ordered.toReversed());
    assert.deepEqual(await Array.fromAsync(appended.scanAppends({
      fromSnapshotExclusive: sorted.metadata['current-snapshot-id'],
    })), ordered);
    assert.ok((await appended.planFiles()).every(({ file }) =>
      file.sortOrderId === 1));
  },
);

test(
  'forces full bounds for order-preserving partition sources across data writers',
  async (t) => {
    const shape = {
      ...schema,
      fields: [
        ...schema.fields,
        { id: 2, name: 'label', type: 'string', required: true },
        { id: 3, name: 'category', type: 'string', required: true },
      ],
    };
    const spec = {
      'spec-id': 0,
      fields: [
        {
          'source-id': 2,
          'field-id': 1000,
          name: 'label_prefix',
          transform: 'truncate[4]',
        },
        {
          'source-id': 3,
          'field-id': 1001,
          name: 'category_bucket',
          transform: 'bucket[4]',
        },
      ],
    };
    const properties = {
      'write.metadata.metrics.default': 'counts',
      'write.metadata.metrics.column.label': 'none',
    };
    for (const [format, sorted] of [
      ['avro', false],
      ['parquet', false],
      ['parquet', true],
    ]) {
      const root = await directory(t);
      const empty = await LocalTable.create(root, shape, {
        partitionSpec: spec,
        properties,
        ...(sorted && { sortOrder }),
      });
      const table = await empty.append(
        [
          { id: 2, label: 'same prefix - z', category: 'x' },
          { id: 1, label: 'same prefix - a', category: 'x' },
        ],
        { format },
      );
      const [{ file }] = await table.planFiles();
      for (const described of [file, await table.describeDataFile(file.path)]) {
        assert.equal(
          Buffer.from(described.lowerBounds.get(2)).toString(),
          'same prefix - a',
        );
        assert.equal(
          Buffer.from(described.upperBounds.get(2)).toString(),
          'same prefix - z',
        );
        assert.equal(described.valueCounts.get(3), 2n);
        assert.equal(described.lowerBounds.has(3), false);
      }
      assert.deepEqual(
        await table.planFiles({
          where: { op: 'eq', column: 'label', value: 'same prefix - zz' },
        }),
        [],
      );
    }
  },
);

for (const format of ['avro', 'parquet']) {
  test(`default ${format
    } data files span input buffers and report their final size`, async (t) => {
    const root = await directory(t);
    const empty = await LocalTable.create(root, schema, { formatVersion: 2 });
    const progress = [];
    const onProgress = (event) => progress.push(event);
    async function* input() {
      yield* rows(200_000);
      const [staged] = await readdir(join(root, 'data'));
      assert.ok(staged?.endsWith('.' + format));
      assert.equal(
        (await empty.refresh()).metadataLocation,
        empty.metadataLocation,
      );
      yield { id: 200_000 };
    }
    const table =
      format === 'parquet'
        ? await empty.transaction(
            async (tx) => {
              await tx.table.append(input(), { format });
            },
            { onProgress },
          )
        : await empty.append(input(), { format, onProgress });
    const tasks = await table.planFiles();
    assert.equal(tasks.length, 1);
    const { file } = tasks[0];
    assert.equal(file.recordCount, 200_001n);
    assert.equal(file.fileSize, await localFileIO.size(file.path));
    assert.equal(file.lowerBounds.get(1).readInt32LE(), 0);
    assert.equal(file.upperBounds.get(1).readInt32LE(), 200_000);
    if (format === 'parquet') {
      assert.ok(file.splitOffsets.length >= 3);
    }
    const dataProgress = progress.filter(
      (event) =>
        event.path?.endsWith('.' + format) && event.path.includes('/data/'),
    );
    assert.deepEqual(dataProgress, [
      {
        phase: 'file',
        path: file.path,
        filesWritten: 1,
        bytesWritten: file.fileSize,
      },
    ]);
    const values = [0, 99_999, 100_000, 199_999, 200_000];
    assert.deepEqual(
      await Array.fromAsync(
        table.scan({ where: { op: 'in', column: 'id', values } }),
      ),
      values.map((id) => ({ id })),
    );
  });
}

test('a configured byte limit rolls between Parquet input buffers', async (
  t) => {
  const root = await directory(t);
  const limit = 500_000n;
  const empty = await LocalTable.create(root, schema, {
    formatVersion: 2,
    properties: {
      'write.target-file-size-bytes': String(limit),
      'write.parquet.compression-codec': 'uncompressed',
      'parquet.enable.dictionary': 'false',
    },
  });
  const table = await empty.append(rows(200_003), { format: 'parquet' });
  const files = (await table.planFiles()).map(({ file }) => file);
  assert.equal(files.length, 2);
  assert.deepEqual(
    files.map((file) => file.recordCount),
    [100_000n, 100_003n],
  );
  for (const file of files) {
    assert.ok(file.fileSize <= limit);
    assert.equal(file.fileSize, await localFileIO.size(file.path));
  }
  const values = [99_999, 100_000, 199_999, 200_000, 200_002];
  assert.deepEqual(
    await Array.fromAsync(
      table.scan({ where: { op: 'in', column: 'id', values } }),
    ),
    values.map((id) => ({ id })),
  );
});

for (const format of ['avro', 'parquet']) {
  test(`the ${format} row cap applies independently to interleaved partitions`,
    async (t) => {
    const root = await directory(t);
    const empty = await LocalTable.create(root, partitionedSchema, {
      formatVersion: 3,
      partitionSpec,
    });
    const input = Array.from({ length: 10 }, (_, id) => ({
      id,
      group: id % 2,
    }));
    const table = await empty.append(input, {
      format,
      maxRowsPerFile: 3,
      partitionWriter: { mode: 'bounded', maxOpenFiles: 2 },
    });
    const tasks = await table.planFiles();
    assert.equal(tasks.length, 4);
    for (const group of [0, 1]) {
      const count = tasks
        .filter(({ file }) => file.partition.group === group)
        .map(({ file }) => file.recordCount)
        .sort();
      assert.deepEqual(count, [2n, 3n]);
    }
    assert.deepEqual(
      (await Array.fromAsync(table.scan())).sort((a, b) => a.id - b.id),
      input,
    );
  });
}

test(
  'a Parquet row cap can span input buffers and split a later buffer',
  async (t) => {
    const root = await directory(t);
    const empty = await LocalTable.create(root, schema, { formatVersion: 2 });
    const table = await empty.append(rows(100_003), {
      maxRowsPerFile: 100_002,
    });
    const files = (await table.planFiles()).map(({ file }) => file);
    assert.deepEqual(
      files.map((file) => file.recordCount),
      [100_002n, 1n],
    );
    assert.ok(files[0].splitOffsets.length >= 2);
    const values = [99_999, 100_000, 100_001, 100_002];
    const where = { op: 'in', column: 'id', values };
    assert.deepEqual(
      await Array.fromAsync(table.scan({ where })),
      values.map((id) => ({ id })),
    );
  },
);

test(
  'verified sorted input keeps one file across buffers and retains sort-field metrics',
  async (t) => {
    const root = await directory(t);
    const empty = await LocalTable.create(root, schema, {
      sortOrder,
      formatVersion: 2,
      properties: {
        'write.metadata.metrics.default': 'none',
      },
    });
    const table = await empty.append(rows(200_001), {
      sortedInput: true,
      maxRowsPerFile: 210_000,
    });
    const files = (await table.planFiles()).map(({ file }) => file);
    assert.equal(files.length, 1);
    const [file] = files;
    assert.equal(file.recordCount, 200_001n);
    assert.equal(file.sortOrderId, 1);
    assert.equal(file.lowerBounds.get(1).readInt32LE(), 0);
    assert.equal(file.upperBounds.get(1).readInt32LE(), 200_000);
    assert.ok(file.splitOffsets.length >= 3);
    const values = [0, 99_999, 100_000, 199_999, 200_000];
    const found = await Array.fromAsync(
      table.scan({ where: { op: 'in', column: 'id', values } }),
    );
    assert.deepEqual(
      found.map(({ id }) => id),
      values,
    );
  },
);

test(
  'verified sorted input rejects a later unsorted batch and discards its staged file',
  async (t) => {
    const root = await directory(t);
    const empty = await LocalTable.create(root, schema, {
      sortOrder,
      formatVersion: 3,
    });
    async function* input() {
      yield* rows(200_000);
      assert.equal((await readdir(join(root, 'data'))).length, 1);
      yield { id: 3 };
    }
    await assert.rejects(
      empty.append(input(), { sortedInput: true }),
      /do not follow the table sort order/,
    );
    assert.deepEqual(await readdir(join(root, 'data')), []);
    assert.equal(
      (await empty.refresh()).metadataLocation,
      empty.metadataLocation,
    );
  },
);

test(
  'verified input uses transformed sort keys and restarts verification for each file',
  async (t) => {
    const root = await directory(t);
    const empty = await LocalTable.create(root, schema, {
      sortOrder: {
        ...sortOrder,
        fields: [
          {
            ...sortOrder.fields[0],
            transform: 'truncate[10]',
            direction: 'desc',
          },
        ],
      },
    });
    const input = [21, 24, 18, 70, 73, 61].map((id) => ({ id }));
    const table = await empty.append(input, {
      sortedInput: true,
      maxRowsPerFile: 3,
    });
    const tasks = await table.planFiles();
    assert.deepEqual(
      tasks.map(({ file }) => [file.recordCount, file.sortOrderId]),
      [
        [3n, 1],
        [3n, 1],
      ],
    );
    assert.deepEqual(await Array.fromAsync(table.scan()), input);
    await assert.rejects(
      empty.append([{ id: 0 }, { id: 21 }], { sortedInput: true }),
      /do not follow the table sort order/,
    );
  },
);

test(
  'row-capped Parquet writes preserve accepted rows when a later batch must split by bytes',
  async (t) => {
    const root = await directory(t);
    const shape = {
      ...partitionedSchema,
      fields: [
        ...partitionedSchema.fields,
        { id: 3, name: 'message', type: 'string', required: true },
      ],
    };
    const limit = 2048n;
    const empty = await LocalTable.create(root, shape, {
      formatVersion: 3,
      partitionSpec,
      properties: {
        'write.target-file-size-bytes': String(limit),
        'write.parquet.compression-codec': 'uncompressed',
        'parquet.enable.dictionary': 'false',
      },
    });
    const input = Array.from({ length: 12 }, (_, id) => ({
      id,
      group: id % 2,
      message: id === 4 ? 'x'.repeat(8192) : 'short',
    }));
    const table = await empty.append(input, { maxRowsPerFile: 4 });
    const tasks = await table.planFiles();
    const oversized = tasks.filter(({ file }) => file.fileSize > limit);
    assert.equal(oversized.length, 1);
    assert.equal(oversized[0].file.recordCount, 1n);
    assert.deepEqual(await Array.fromAsync(table.scan(undefined, oversized)), [
      input[4],
    ]);
    assert.ok(tasks.every(({ file }) => file.recordCount <= 4n));
    assert.deepEqual(
      (await Array.fromAsync(table.scan())).sort((a, b) => a.id - b.id),
      input,
    );
  },
);

test(
  'a file appender merges exact and row-derived metrics from accepted Parquet batches',
  async () => {
    const shape = {
      ...schema,
      fields: [
        ...schema.fields,
        { id: 2, name: 'text', type: 'string', required: false },
        { id: 3, name: 'raw', type: 'binary', required: false },
        { id: 4, name: 'score', type: 'double', required: false },
        {
          id: 5,
          name: 'details',
          required: false,
          type: {
            type: 'struct',
            fields: [{ id: 6, name: 'count', type: 'int', required: true }],
          },
        },
      ],
    };
    const properties = {
      'write.metadata.metrics.default': 'truncate(2)',
      'write.metadata.metrics.column.id': 'counts',
    };
    const first = [
      {
        id: 1,
        text: null,
        raw: Uint8Array.of(3, 1, 2),
        score: NaN,
        details: null,
      },
      { id: 2, text: null, raw: null, score: -0, details: { count: 7 } },
    ];
    const last = [
      {
        id: 3,
        text: '雪丸山',
        raw: Uint8Array.of(2, 1, 2),
        score: 0,
        details: { count: -7 },
      },
      {
        id: 4,
        text: '青空色',
        raw: Uint8Array.of(4, 255, 2),
        score: null,
        details: null,
      },
    ];
    const appender = await dataFileAppender(
      'parquet',
      shape,
      shape,
      properties,
    );
    const start = appender.append(first);
    const size = appender.byteLength;
    assert.equal(
      appender.append([{ id: 5, text: 'Z', score: 999 }], size + 1n),
      undefined,
    );
    assert.equal(appender.byteLength, size);
    const end = appender.append(last);
    const result = appender.finish();
    assert.equal(result.recordCount, 4n);
    assert.equal(
      result.fileSize,
      BigInt(start.length + end.length + result.bytes.length),
    );
    assert.equal(result.splitOffsets.length, 2);
    const expected = fileMetricsWriter(shape, properties)(
      first.concat(last),
      result.metrics.columnSizes,
    );
    assert.deepEqual(result.metrics, expected);
  },
);
