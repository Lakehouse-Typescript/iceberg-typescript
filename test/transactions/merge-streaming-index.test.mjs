import assert from 'node:assert/strict';
import { test } from 'node:test';
import { local, read, row } from './merge-fixture.mjs';

function streamingIndex() {
  const entries = new Map();
  const state = { visits: 0, closed: false };
  const index = {
    get size() {
      return entries.size;
    },
    add(key, entry) {
      const values = entries.get(key) ?? [];
      values.push(entry);
      entries.set(key, values);
    },
    get() {
      throw new Error('Expected a streaming lookup');
    },
    *matches(key) {
      for (const entry of entries.get(key) ?? []) {
        state.visits += 1;
        yield entry;
      }
    },
    *rows() {
      for (const values of entries.values()) {
        yield* values;
      }
    },
    *representatives() {
      for (const values of entries.values()) {
        yield values[0];
      }
    },
    close() {
      state.closed = true;
    },
  };
  return { index, state };
}

test('stops a streaming lookup at the second matching source row', async (t) => {
  let table = await local(t);
  table = await table.append([row(1, 'target', 1)], { format: 'avro' });
  const { index, state } = streamingIndex();
  await assert.rejects(
    table.mergeInto(
      [row(1, 'source', 2), row(1, 'source', 3), row(1, 'source', 4)],
      { createSourceIndex: async () => index },
    ),
    /MERGE cardinality violation/u,
  );
  assert.equal(state.visits, 2);
  assert.equal(state.closed, true);
  assert.deepEqual(await read(table), [row(1, 'target', 1)]);
});

test('marks only matching rows when updates are disabled', async (t) => {
  let table = await local(t);
  table = await table.append([row(1, 'target', 1)], { format: 'avro' });
  const { index, state } = streamingIndex();
  const unmatched = [];
  table = await table.mergeInto(
    [row(1, 'source', 2), row(1, 'source', 3), row(1, 'source', 4)],
    {
      createSourceIndex: async () => index,
      onMatch: (_target, source) => source.value % 2 === 0,
      whenMatched: null,
      whenNotMatched: (source) => {
        unmatched.push(source.value);
      },
    },
  );
  assert.deepEqual(unmatched, [3]);
  assert.deepEqual(await read(table), [row(1, 'target', 1)]);
  assert.equal(state.closed, true);
});
