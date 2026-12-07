import assert from 'node:assert/strict';
import test from 'node:test';
import { localFileIO } from '../../dist/entrypoints/storage.js';
import { create, current, values } from './snapshot-fixture.mjs';

test('writes the v4 root manifest byte size into its snapshot', async (t) => {
  const table = await (await create(t, 4)).append(values([1, 2]));
  const snapshot = current(table);
  const bytes = await localFileIO.read(snapshot['root-manifest']);
  assert.equal(snapshot['root-size-in-bytes'], BigInt(bytes.byteLength));
});
