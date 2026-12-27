import assert from 'node:assert/strict';
import { readdir } from 'node:fs/promises';
import { join } from 'node:path';
import { test } from 'node:test';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { localFileIO } from '../../dist/entrypoints/storage.js';
import { partitionRouter } from '../../dist/write/partitions/routing.js';
import { murmur3, partitionKey } from '../../dist/values/partition.js';
import { PartitionFileWriters } from '../../dist/partition/writer.js';
import {
  directory,
  partitionSpec,
  partitionedSchema,
} from './write-rolling-fixture.mjs';

test('interleaved partition routes preserve signed zero and binary content', () => {
  const router = (type) => partitionRouter({
    ...partitionedSchema,
    fields: [{ id: 2, name: 'group', type, required: false }],
  }, partitionSpec);
  const route = router('double');
  for (const group of [0, 1, -0, 0, null, NaN, 1, NaN, null, -0]) {
    const { partition, key } = route({ group });
    assert.deepEqual(partition, { group });
    assert.equal(key, partitionKey({ group }));
  }

  const binary = router('binary');
  const bytes = Uint8Array.of(1);
  const first = binary({ group: bytes });
  bytes[0] = 2;
  assert.notEqual(binary({ group: bytes }).key, first.key);
});

test('calendar routing uses UTC days and revalidates each source value', () => {
  function reader(type, transform) {
    const route = partitionRouter({
      ...partitionedSchema,
      fields: [{ id: 2, name: 'group', type, required: false }],
    }, {
      ...partitionSpec,
      fields: [{ ...partitionSpec.fields[0], name: 'period', transform }],
    });
    return (group) => route({ group }).partition.period;
  }

  const month = reader('timestamptz_ns', 'month');
  assert.equal(month(-1n), -1);
  assert.equal(month(0n), 0);
  assert.equal(month(1n), 0);
  assert.equal(month(null), null);
  assert.equal(month('1970-01-01T00:30:00+01:00'), -1);
  assert.equal(month('1969-12-31T23:30:00-01:00'), 0);
  assert.equal(month(-(1n << 63n)), -3508);
  assert.equal(month((1n << 63n) - 1n), 3507);
  assert.throws(() => month(1n << 63n), { icebergCode: 'INVALID_ARGUMENT' });

  const day = reader('timestamp', 'day');
  const date = new Date(0);
  assert.equal(day(date), 0);
  date.setTime(-1);
  assert.equal(day(date), -1);
  assert.equal(day(-86_400_000_000n), -1);
  assert.equal(day(-86_400_000_001n), -2);

  const year = reader('date', 'year');
  assert.equal(year('2000-02-29'), 30);
  assert.throws(() => year('1900-02-29'), { icebergCode: 'INVALID_ARGUMENT' });
  assert.equal(year(-2_147_483_648), -5_879_611);
  assert.equal(year(2_147_483_647), 5_879_610);
});

test('bucket routing keeps source integers across packed and ordinary rows',
  async (t) => {
    const spec = {
      ...partitionSpec,
      fields: [{
        ...partitionSpec.fields[0], name: 'bucket', transform: 'bucket[7]',
      }],
    };
    const empty = await LocalTable.create(
      await directory(t), partitionedSchema,
      { formatVersion: 2, partitionSpec: spec },
    );
    const input = Array.from({ length: 16_400 }, (_, id) => {
      const group = Math.imul(id, 0x9e3779b1);
      return id % 3 === 0 ? { group, id } : { id, group };
    });
    const table = await empty.append(input);
    const tasks = await table.planFiles();
    assert.equal(tasks.length, 7);
    const bytes = Buffer.alloc(8);
    const found = [];
    for (const task of tasks) {
      for await (const row of table.scan({}, [task])) {
        bytes.writeBigInt64LE(BigInt(row.group));
        assert.equal(
          task.file.partition.bucket, (murmur3(bytes) & 0x7fffffff) % 7,
        );
        found.push(row);
      }
    }
    assert.deepEqual(found.sort((a, b) => a.id - b.id), input);

    // -1 and 1 share bucket 5. The intervening 0 belongs to bucket 1.
    const options = { partitionWriter: { mode: 'clustered' } };
    const rows = [-1, 1, 0].map((group, id) => ({ id, group }));
    const clustered = await table.append(rows, options);
    await assert.rejects(
      clustered.append([rows[0], rows[2], rows[1]], options),
      /returned to a completed partition/,
    );
  },
);

test('string routing preserves partition keys beyond the cache limits', () => {
  const route = partitionRouter({
    ...partitionedSchema,
    fields: [{ id: 2, name: 'group', type: 'string', required: true }],
  }, partitionSpec);
  const groups = Array.from({ length: 80 }, (_, i) => 'region-' + i);
  groups.push('x'.repeat(512), '__proto__', 'region-1', 'region-79');
  for (const group of groups) {
    const { partition, key } = route({ group });
    assert.deepEqual(partition, { group });
    assert.equal(key, partitionKey({ group }));
  }
});

test(
  'whole-object writes keep multiple partition files open across input buffers',
  async (t) => {
    const root = await directory(t);
    const empty = await LocalTable.create(root, partitionedSchema, {
      formatVersion: 2,
      partitionSpec,
    });
    function* input() {
      for (let id = 0; id < 100_002; id++) {
        yield { id, group: id % 2 };
      }
    }
    const createWriter = localFileIO.createWriter;
    t.after(() => {
      localFileIO.createWriter = createWriter;
    });
    let declined = 0;
    localFileIO.createWriter = async () => {
      declined++;
    };
    await empty.transaction(async (tx) => {
      await tx.table.append(input(), { format: 'parquet' });
    });
    const table = await empty.refresh();
    const tasks = await table.planFiles();
    assert.equal(declined, 2);
    assert.equal(tasks.length, 2);
    assert.deepEqual(
      tasks.map(({ file }) => file.partition.group).sort(),
      [0, 1],
    );
    assert.ok(tasks.every(({ file }) => file.recordCount === 50_001n));
    const values = [99_998, 99_999, 100_000, 100_001];
    const found = await Array.fromAsync(
      table.scan({ where: { op: 'in', column: 'id', values } }),
    );
    assert.deepEqual(
      found.sort((a, b) => a.id - b.id),
      values.map((id) => ({ id, group: id % 2 })),
    );
  },
);

test(
  'bounded routing reuses open files before admitting new partitions',
  async (t) => {
    const root = await directory(t);
    function* input() {
      for (let batch = 0; batch < 3; batch++) {
        for (let offset = 0; offset < 100_000; offset++) {
          yield { id: batch * 100_000 + offset, group: offset % 9 };
        }
      }
    }
    const cases = [
      { path: 'default', count: 11 },
      {
        path: 'expanded',
        count: 9,
        options: { partitionWriter: { mode: 'bounded', maxOpenFiles: 9 } },
      },
    ];
    for (const { path, count, options } of cases) {
      const empty = await LocalTable.create(
        join(root, path),
        partitionedSchema,
        {
          formatVersion: 2,
          partitionSpec,
        },
      );
      const table = await empty.append(input(), options);
      const files = await table.planFiles();
      assert.equal(files.length, count);
      for (let group = 0; group < 9; group++) {
        const size = files
          .filter(({ file }) => file.partition.group === group)
          .reduce((sum, { file }) => sum + file.recordCount, 0n);
        assert.equal(size, group === 0 ? 33_336n : 33_333n);
      }
    }
  },
);

test(
  'partition routing releases buffered capacity when an output starts streaming',
  async () => {
    const finished = [];
    const mib = 1024n ** 2n;
    const writers = new PartitionFileWriters(undefined, {
      target: 1024n * mib,
      open() {
        let size = 0n;
        let buffered = 0n;
        return {
          get byteLength() {
            return size;
          },
          get bufferedByteLength() {
            return buffered;
          },
          async append([{ bytes, streaming }]) {
            size += bytes;
            buffered = streaming ? 0n : size;
            return true;
          },
        };
      },
      async finish(partition) {
        finished.push(partition.name);
      },
      async writeBuffered() {
        assert.fail('Expected this batch to fit its rolling file');
      },
    });
    await writers.append('a', { name: 'a' }, [{ bytes: 300n * mib }]);
    await writers.append('a', { name: 'a' }, [
      { bytes: 10n * mib, streaming: true },
    ]);
    await writers.append('b', { name: 'b' }, [{ bytes: 300n * mib }]);
    assert.deepEqual(finished, []);
    await writers.append('c', { name: 'c' }, [{ bytes: 240n * mib }]);
    assert.deepEqual(finished, ['b']);
    await writers.finish();
    assert.deepEqual(finished, ['b', 'a', 'c']);
  },
);

test(
  'clustered routing keeps one file across buffers for each transformed partition',
  async (t) => {
    const root = await directory(t);
    const empty = await LocalTable.create(root, partitionedSchema, {
      formatVersion: 2,
      partitionSpec: {
        ...partitionSpec,
        fields: [{ ...partitionSpec.fields[0], transform: 'truncate[8]' }],
      },
    });
    function* input() {
      for (let id = 0; id <= 200_000; id++) {
        yield { id, group: id % 2 ? 23 : 21 };
      }
      yield { id: 200_001, group: 7 };
      yield { id: 200_002, group: 0 };
    }
    const table = await empty.transaction(async (tx) => {
      await tx.table.append(input(), {
        partitionWriter: { mode: 'clustered' },
      });
    });
    const files = (await table.planFiles()).map(({ file }) => [
      file.partition.group,
      file.recordCount,
    ]);
    assert.deepEqual(
      files.sort(([a], [b]) => a - b),
      [
        [0, 2n],
        [16, 200_001n],
      ],
    );
    const values = [0, 99_999, 100_000, 200_000, 200_001, 200_002];
    const found = await Array.fromAsync(
      table.scan({ where: { op: 'in', column: 'id', values } }),
    );
    assert.deepEqual(
      found.sort((a, b) => a.id - b.id).map(({ id, group }) => [id, group]),
      [
        [0, 21],
        [99_999, 23],
        [100_000, 21],
        [200_000, 21],
        [200_001, 7],
        [200_002, 0],
      ],
    );
  },
);

test(
  'clustered routing rejects a reappearing partition and cleans staged files',
  async (t) => {
    const root = await directory(t);
    const empty = await LocalTable.create(root, partitionedSchema, {
      formatVersion: 2,
      partitionSpec,
    });
    async function* input() {
      for (let id = 0; id < 200_000; id++) {
        yield { id, group: 0 };
      }
      const files = await readdir(join(root, 'data', 'group=0'));
      assert.equal(files.length, 1);
      yield { id: 200_000, group: 1 };
      yield { id: 200_001, group: 0 };
    }
    await assert.rejects(
      empty.append(input(), { partitionWriter: { mode: 'clustered' } }),
      /returned to a completed partition/,
    );
    const data = await readdir(join(root, 'data'), {
      recursive: true,
      withFileTypes: true,
    });
    assert.equal(
      data.some((file) => file.isFile()),
      false,
    );
    assert.equal(
      (await empty.refresh()).metadataLocation,
      empty.metadataLocation,
    );
  },
);

test(
  'cached integer routes group nonconsecutive rows and enforce clustered input',
  async (t) => {
    const root = await directory(t);
    const empty = await LocalTable.create(root, partitionedSchema, {
      formatVersion: 2,
      partitionSpec,
    });
    const input = [-1, 0, 1, 0, -1, 1].map((group, id) => ({ id, group }));
    await assert.rejects(
      empty.append(input, { partitionWriter: { mode: 'clustered' } }),
      /returned to a completed partition/,
    );

    const table = await empty.append(input);
    const partitions = (await table.planFiles()).map(({ file }) => [
      file.partition.group,
      file.recordCount,
    ]);
    assert.deepEqual(
      partitions.sort(([a], [b]) => a - b),
      [
        [-1, 2n],
        [0, 2n],
        [1, 2n],
      ],
    );
    assert.deepEqual(
      (await Array.fromAsync(table.scan())).sort((a, b) => a.id - b.id),
      input,
    );
  },
);
