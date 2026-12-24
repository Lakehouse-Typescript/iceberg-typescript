import assert from 'node:assert/strict';
import { test } from 'node:test';
import { decodeSingleValue } from '../../dist/entrypoints/expressions.js';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { firstSpec, paths, row, schema, sorted } from
  './append-files-fixture.mjs';

const columns = Symbol.for('iceberg-typescript.write-columns.v1');

function input(batches) {
  return {
    [columns]: { names: ['id', 'region'], batches },
    [Symbol.asyncIterator]() { assert.fail('opened row fallback'); },
  };
}

test('column appends retain batch offsets across file boundaries', async t => {
  const table = await LocalTable.create((await paths(t)).table, schema);
  const source = input(async function* () {
    for (const [start, rowCount] of [[0, 2], [2, 0], [2, 8]]) {
      yield { rowCount, get(i, slot) {
        if (slot === 0) {
          return BigInt(start + i);
        }
        return (start + i) % 2 ? 'east' : null;
      } };
    }
  });
  const updated = await table.append(source, { maxRowsPerFile: 3 });
  assert.equal((await updated.planFiles()).length, 4);
  assert.deepEqual(sorted(await Array.fromAsync(updated.scan())),
    Array.from({ length: 10 }, (_, i) => row(i, i % 2 ? 'east' : null)));
});

test('mismatched field order opens only the row stream', async t => {
  const table = await LocalTable.create((await paths(t)).table, schema);
  const updated = await table.append({
    [columns]: { names: ['region', 'id'], batches: () => assert.fail() },
    async *[Symbol.asyncIterator]() { yield row(1, 'east'); },
  });
  assert.deepEqual(await Array.fromAsync(updated.scan()), [row(1, 'east')]);
});

test('invalid batches and required nulls never commit', async t => {
  const path = (await paths(t)).table;
  const table = await LocalTable.create(path, schema);
  for (const rowCount of [-1, 1.5, 1]) {
    await assert.rejects(table.append(input(async function* () {
      yield { rowCount, get: () => null };
    })), { icebergCode: 'INVALID_ARGUMENT' });
  }
  assert.equal(await (await LocalTable.open(path)).countRows(), 0n);
});

test('partition routing uses rows even with matching column names', async t => {
  const table = await LocalTable.create((await paths(t)).table, schema, {
    formatVersion: 2, partitionSpec: firstSpec,
  });
  const updated = await table.append({
    [columns]: { names: ['id', 'region'], batches: () => assert.fail() },
    async *[Symbol.asyncIterator]() {
      yield row(1, 'east');
      yield row(2, 'west');
    },
  });
  assert.equal((await updated.planFiles()).length, 2);
  assert.deepEqual(sorted(await Array.fromAsync(updated.scan())),
    [row(1, 'east'), row(2, 'west')]);
});

test('flat decimal batches retain exact coefficients across files and reject lossy values', async t => {
  const path = (await paths(t)).table;
  const table = await LocalTable.create(path, {
    ...schema,
    fields: [schema.fields[0], {...schema.fields[1], type: 'decimal(24,2)'}],
  });
  const batch = values => input(async function* () {
    yield {
      rowCount: values.length,
      get: (i, slot) => slot ? values[i] : BigInt(i),
    };
  });
  for (const invalid of ['1.001', '10000000000000000000000.00']) {
    await assert.rejects(table.append(batch([invalid])), {
      icebergCode: 'INVALID_ARGUMENT',
    });
  }
  assert.equal(await (await LocalTable.open(path)).countRows(), 0n);
  const values = ['-1234567890123456789012.34', null, '0.01', '1.20', 5n];
  const updated = await table.append(batch(values), {maxRowsPerFile: 2});
  const files = (await updated.planFiles()).map(({file}) => file);
  assert.equal(files.length, 3);
  const decode = bytes => decodeSingleValue('decimal(24,2)', bytes);
  assert.deepEqual(files.map(file => [
    decode(file.lowerBounds.get(2)),
    decode(file.upperBounds.get(2)),
    file.nullCounts.get(2),
  ]).sort(), [
    [values[0], values[0], 1n], ['0.01', '1.20', 0n], ['5.00', '5.00', 0n],
  ].sort());
  const rows = sorted(await Array.fromAsync(updated.scan()));
  assert.deepEqual(
    rows.map(item => item.region), [...values.slice(0, 4), '5.00'],
  );
});

test('decimal defaults and null-only metrics survive flat row writes', async t => {
  for (const precision of [9, 18, 38]) {
    const type = 'decimal(' + precision + ',2)';
    const path = (await paths(t)).table;
    const empty = await LocalTable.create(path, {
      ...schema,
      fields: [
        schema.fields[0],
        {...schema.fields[1], type, 'write-default': '-1.25'},
      ],
    }, {formatVersion: 3});
    const updated = await empty.append([
      {id: 0n}, {id: 1n, region: null}, {id: 2n, region: '0.05'},
    ], {maxRowsPerFile: 1});
    const rows = sorted(await Array.fromAsync(updated.scan()));
    assert.deepEqual(rows.map(item => item.region), ['-1.25', null, '0.05']);
    for (const {file} of await updated.planFiles()) {
      const id = Number(decodeSingleValue('long', file.lowerBounds.get(1)));
      const expected = rows[id].region;
      assert.equal(file.nullCounts.get(2), expected === null ? 1n : 0n);
      for (const bounds of [file.lowerBounds, file.upperBounds]) {
        const bytes = bounds.get(2);
        assert.equal(bytes ? decodeSingleValue(type, bytes) : null, expected);
      }
    }
  }
});
