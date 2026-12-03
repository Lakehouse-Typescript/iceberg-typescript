import assert from 'node:assert/strict';
import { mkdtemp, readdir, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { copyWriteRow } from '../../dist/write/rows/copy.js';
import { sorted } from './write-snapshot-fixture.mjs';

test(
  'snapshots array rows and respects custom iterators, thenables, and write cleanup',
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), 'iceberg-array-write-'));
    t.after(() => rm(root, { recursive: true, force: true }));
    const schema = {
      type: 'struct',
      'schema-id': 0,
      fields: [
        { id: 1, name: 'id', type: 'int', required: true },
        { id: 2, name: 'payload', type: 'binary', required: true },
      ],
    };
    const makeRow = (id) => ({ id, payload: Uint8Array.of(id) });
    const expected = [makeRow(1), makeRow(2)];
    const shared = makeRow(0);
    const array = new Array(2);
    for (let index = 0; index < array.length; index++) {
      Object.defineProperty(array, String(index), {
        get() {
          shared.id = index + 1;
          shared.payload[0] = index + 1;
          return shared;
        },
      });
    }
    const sync = [makeRow(99)];
    sync[Symbol.iterator] = function* () {
      const row = makeRow(0);
      for (const id of [1, 2]) {
        row.id = id;
        row.payload[0] = id;
        yield row;
      }
    };
    const asyncRows = [makeRow(99)];
    asyncRows[Symbol.asyncIterator] = async function* () {
      yield* expected;
    };
    let thenReads = 0;
    const thenable = {
      // oxlint-disable-next-line unicorn/no-thenable
      get then() {
        thenReads++;
        return (resolve) => resolve(makeRow(2));
      },
    };
    const proxy = new Proxy(expected, {
      has() {
        throw new Error('unexpected membership check');
      },
    });
    const inputs = [
      array,
      sync,
      asyncRows,
      proxy,
      [Promise.resolve(makeRow(1)), thenable],
    ];
    for (const [index, input] of inputs.entries()) {
      const table = await LocalTable.create(join(root, String(index)), schema);
      const appended = await table.append(input, { maxRowsPerFile: 1 });
      assert.deepEqual(
        sorted(await Array.fromAsync(appended.scan())),
        expected,
      );
      assert.equal((await appended.planFiles()).length, 2);
    }
    assert.equal(thenReads, 1);
    const dir = join(root, 'failure');
    const table = await LocalTable.create(dir, schema);
    await assert.rejects(
      table.append([makeRow(1), { id: 2 }], { maxRowsPerFile: 1 }),
      /Missing required field/,
    );
    assert.deepEqual(await readdir(join(dir, 'data')), []);
    assert.equal(await table.countRows(), 0n);
  },
);

test(
  'snapshots scalar properties, aliases, and cycles with one read per property',
  () => {
    const buffer = Uint8Array.of(1, 2, 3);
    const row = Object.create(null);
    let reads = 0;
    Object.defineProperty(row, 'amount', {
      enumerable: true,
      get() {
        reads++;
        return 7n;
      },
    });
    row.__proto__ = 'column';
    row.first = buffer;
    row.second = buffer;
    row.back = row;
    const copy = copyWriteRow(row);
    assert.equal(reads, 1);
    assert.equal(Object.getPrototypeOf(copy), null);
    assert.equal(copy.__proto__, 'column');
    assert.equal(copy.amount, 7n);
    assert.equal(copy.first, copy.second);
    assert.equal(copy.back, copy);
    buffer.fill(9);
    assert.deepEqual(copy.first, Uint8Array.of(1, 2, 3));
  },
);

test(
  'snapshots reused binary views before buffering and deriving Parquet partitions',
  async (t) => {
    const path = await mkdtemp(
      join(tmpdir(), 'iceberg-stream-binary-partition-'),
    );
    t.after(() => rm(path, { recursive: true, force: true }));
    const shape = {
      type: 'struct',
      'schema-id': 0,
      fields: [
        { id: 1, name: 'id', type: 'long', required: true },
        { id: 2, name: 'key', type: 'binary', required: true },
        {
          id: 3,
          name: 'items',
          required: true,
          type: {
            type: 'list',
            'element-id': 4,
            element: 'binary',
            'element-required': false,
          },
        },
        {
          id: 5,
          name: 'lookup',
          required: true,
          type: {
            type: 'map',
            'key-id': 6,
            key: 'string',
            'value-id': 7,
            value: 'fixed[3]',
            'value-required': true,
          },
        },
        { id: 8, name: 'at', type: 'timestamptz', required: true },
      ],
    };
    let table = await LocalTable.create(path, shape, {
      formatVersion: 3,
      partitionSpec: {
        'spec-id': 0,
        fields: [
          {
            'source-id': 2,
            'field-id': 1000,
            name: 'key_part',
            transform: 'identity',
          },
        ],
      },
    });
    const slab = Buffer.alloc(128 * 1024);
    const key = slab.subarray(4096, 4098);
    const item = slab.subarray(65_536, 65_539);
    const fixed = slab.subarray(97_000, 97_003);
    const reused = {
      id: 0n,
      key,
      items: [item, null],
      lookup: new Map([['value', fixed]]),
      at: new Date(0),
    };
    const snapshot = copyWriteRow(reused);
    assert.equal(snapshot.key.buffer.byteLength, 2);
    assert.equal(snapshot.items[0].buffer.byteLength, 3);
    assert.equal(snapshot.lookup.get('value').buffer.byteLength, 3);

    table = await table.append(
      (async function* () {
        for (let i = 0; i < 12; i++) {
          reused.id = BigInt(i);
          key.set([i % 3, 0xab]);
          item.fill(i);
          fixed.fill(i + 1);
          reused.at.setTime(i * 1000);
          yield reused;
        }
        slab.fill(0xff);
        reused.at.setTime(0);
        reused.lookup.clear();
      })(),
    );
    const files = await table.planFiles();
    assert.deepEqual(
      files.map(({ file }) => [...file.partition.key_part]),
      [
        [0, 0xab],
        [1, 0xab],
        [2, 0xab],
      ],
    );
    const live = sorted(await Array.fromAsync(table.scan({ lineage: true })));
    assert.equal(live.length, 12);
    for (let i = 0; i < live.length; i++) {
      assert.equal(live[i].id, BigInt(i));
      assert.deepEqual([...live[i].key], [i % 3, 0xab]);
      assert.deepEqual([...live[i].items[0]], [i, i, i]);
      assert.equal(live[i].items[1], null);
      assert.deepEqual([...live[i].lookup.get('value')], [i + 1, i + 1, i + 1]);
      assert.equal(live[i].at, BigInt(i) * 1_000_000n);
    }
    const where = { op: 'eq', column: 'key', value: Uint8Array.of(1, 0xab) };
    assert.equal(await table.countRows({ where }), 4n);
    table = await table.compact({ selection: { rewriteAll: true } });
    assert.deepEqual(
      sorted(await Array.fromAsync(table.scan({ lineage: true }))),
      live,
    );

    table = await table.deleteEqual(
      ['key'],
      (async function* () {
        for (const value of [0, 2]) {
          key.set([value, 0xab]);
          yield { key };
        }
        key.fill(0xff);
      })(),
      { partitionSpec: 'current' },
    );
    assert.deepEqual(
      sorted(await Array.fromAsync(table.scan({ columns: ['id'] }))).map(
        (row) => row.id,
      ),
      [1n, 4n, 7n, 10n],
    );
  },
);

test(
  'integer partition routing captures getters once and honors fields they remove',
  async (t) => {
    const directory = await mkdtemp(join(tmpdir(), 'iceberg-int-partition-'));
    t.after(() => rm(directory, { recursive: true, force: true }));
    const definition = {
      type: 'struct',
      'schema-id': 0,
      fields: [
        { id: 1, name: 'id', type: 'int', required: true },
        {
          id: 2,
          name: 'shard',
          type: 'int',
          required: true,
          'initial-default': 3,
          'write-default': 3,
        },
      ],
    };
    const table = await LocalTable.create(directory, definition, {
      formatVersion: 3,
      partitionSpec: {
        'spec-id': 0,
        fields: [
          {
            'source-id': 2,
            'field-id': 1000,
            name: 'shard',
            transform: 'identity',
          },
        ],
      },
    });
    const accesses = [];
    const second = {
      get id() {
        accesses.push('id');
        delete this.shard;
        return 2;
      },
      shard: 9,
    };
    const written = await table.append([
      { id: 1, shard: 1 },
      second,
      { id: 3, shard: 3 },
    ]);
    assert.deepEqual(accesses, ['id']);
    const rows = await Array.fromAsync(written.scan());
    assert.deepEqual(
      rows.sort((a, b) => a.id - b.id),
      [
        { id: 1, shard: 1 },
        { id: 2, shard: 3 },
        { id: 3, shard: 3 },
      ],
    );
    const plans = await written.planFiles();
    assert.deepEqual(
      plans.map(({ file }) => file.partition.shard).sort(),
      [1, 3],
    );
    const array = Object.assign([], { id: 4, shard: 3 });
    Object.setPrototypeOf(array, null);
    await assert.rejects(
      written.append([{ id: 4, shard: 3 }, array]),
      /Expected object for row/,
    );
    assert.equal(
      (await written.refresh()).metadataVersion,
      written.metadataVersion,
    );

    const bulk = Array.from({ length: 16_384 }, (_, index) => ({
      id: index + 10,
      shard: index >> 12,
    }));
    let inputReads = 0;
    Object.defineProperty(bulk, 1, {
      get() {
        inputReads++;
        return Promise.resolve({ id: 11, shard: 3 });
      },
    });
    bulk[700] = {
      get id() {
        accesses.push('bulk id');
        delete this.shard;
        return 710;
      },
      shard: 0,
    };
    bulk[4096] = {
      get id() {
        accesses.push('next id');
        return 4106;
      },
      get shard() {
        accesses.push('next shard');
        return -2147483648;
      },
    };
    bulk[8200] = {
      get shard() {
        accesses.push('reordered shard');
        return -5;
      },
      get id() {
        accesses.push('reordered id');
        return 8210;
      },
    };
    for (let index = 8201; index < 8600; index++) {
      bulk[index] = { shard: index >> 12, id: index + 10 };
    }
    const appended = await written.append(bulk);
    assert.equal(inputReads, 1);
    assert.deepEqual(accesses, [
      'id',
      'bulk id',
      'next id',
      'next shard',
      'reordered shard',
      'reordered id',
    ]);
    assert.equal(await appended.countRows(), 16_387n);
    const found = await Array.fromAsync(
      appended.scan({
        where: { op: 'in', column: 'id', values: [11, 710, 4106, 8210, 8609] },
      }),
    );
    assert.deepEqual(
      found.sort((a, b) => a.id - b.id),
      [
        { id: 11, shard: 3 },
        { id: 710, shard: 3 },
        { id: 4106, shard: -2147483648 },
        { id: 8210, shard: -5 },
        { id: 8609, shard: 2 },
      ],
    );

    const invalid = Array.from({ length: 2048 }, (_, id) => ({ shard: 1, id }));
    const calls = [];
    invalid[777] = {
      get shard() {
        calls.push('shard');
        delete this.id;
        return 1;
      },
      get id() {
        calls.push('id');
        return 777;
      },
    };
    await assert.rejects(appended.append(invalid), /Missing required field id/);
    assert.deepEqual(calls, ['shard']);
    assert.equal(
      (await appended.refresh()).metadataVersion,
      appended.metadataVersion,
    );
  },
);
