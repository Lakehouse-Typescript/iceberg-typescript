import assert from 'node:assert/strict';
import { test } from 'node:test';
import { create } from '../metadata/snapshot-refs-fixture.mjs';

test('rejects a null required field even when an update matches no rows', async (t) => {
  const table = await create(t);
  await assert.rejects(
    table.updateWhere({ op: 'eq', column: 'id', value: 1n }, { id: null }),
    /Required field id cannot be null/,
  );
});
