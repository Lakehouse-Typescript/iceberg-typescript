import assert from 'node:assert/strict';
import { test } from 'node:test';
import { local, read, row } from './merge-fixture.mjs';

test('validates merge refs, keys, and null-key modes', async (t) => {
  let table = await local(t);
  table = await table.append([row(1, 'keep', 1)]);

  await assert.rejects(
    table.mergeInto([row(1, 'keep', 2)], { branch: 'unknown' }),
    { icebergCode: 'INVALID_ARGUMENT' },
  );
  await assert.rejects(
    table.mergeInto([row(1, 'keep', 2)], { keys: [] }),
    { icebergCode: 'INVALID_ARGUMENT' },
  );
  await assert.rejects(
    table.mergeInto([row(1, 'keep', 2)], {
      nullKeysMatch: [true, false],
    }),
    { icebergCode: 'INVALID_ARGUMENT' },
  );
  assert.equal(await table.mergeInto([]), table);
});

test('plans keyed and ON matches with target filters', async (t) => {
  let table = await local(t);
  table = await table.append([
    row(1, 'keep', 1),
    row(2, 'skip', 2),
  ]);
  const targetFilter = {
    op: 'eq',
    column: 'region',
    value: 'keep',
  };
  const signal = new AbortController().signal;

  table = await table.mergeInto([{ id: 1, value: 10 }], {
    nullKeysMatch: [true],
    targetFilter,
    signal,
    orc: {},
    format: 'avro',
    whenMatched: (_target, source) => ({
      action: 'update',
      values: { value: source.value },
    }),
  });
  assert.deepEqual(await read(table), [row(1, 'keep', 10), row(2, 'skip', 2)]);
  assert.ok(
    (await table.planFiles()).every((task) => task.file.format === 'AVRO'),
  );

  table = await table.mergeInto([{ id: 1, value: 11 }], {
    onMatch: (target, source) => target.id === BigInt(source.id),
    targetFilter,
    whenNotMatched: null,
    whenMatched: (_target, source) => ({
      action: 'update',
      values: { value: source.value },
    }),
  });
  assert.deepEqual(await read(table), [row(1, 'keep', 11), row(2, 'skip', 2)]);
});
