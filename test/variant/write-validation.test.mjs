import assert from 'node:assert/strict';
import { test } from 'node:test';
import { LocalTable } from '../../dist/entrypoints/table.js';
import {
  decodeVariant, encodeVariant,
} from '../../dist/entrypoints/variant.js';
import { paths } from '../writes/append-files-fixture.mjs';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'id', type: 'long', required: true },
    { id: 2, name: 'payload', type: 'variant', required: false },
  ],
};

for (const format of ['avro', 'parquet', 'orc']) {
  test(`validates encoded Variant values before a v3 ${format} commit`, async (
    t,
  ) => {
    const { table: location } = await paths(t);
    const table = await LocalTable.create(location, schema, {
      formatVersion: 3,
    });
    const payload = encodeVariant({ nested: [0n, 'value'] });
    for (const bad of [
      { ...payload, metadata: Uint8Array.of(0) },
      { ...payload, value: payload.value.subarray(0, -1) },
    ]) {
      await assert.rejects(
        table.append([{ id: 1n, payload: bad }], { format }),
        /Variant metadata version|Invalid Variant object size/,
      );
      const refreshed = await table.refresh();
      assert.equal(refreshed.metadataLocation, table.metadataLocation);
    }
    for (const plain of [{ nested: [1] }, { metadata: Uint8Array.of(1) }]) {
      await assert.rejects(
        table.append([{ id: 1n, payload: plain }], { format }),
        { icebergCode: 'INVALID_ARGUMENT', message: /encodeVariant/ },
      );
      assert.equal(
        (await table.refresh()).metadataLocation, table.metadataLocation,
      );
    }
    const appended = await table.append([{ id: 1n, payload }], { format });
    const [result] = await Array.fromAsync(appended.scan());
    assert.deepEqual(decodeVariant(result.payload), { nested: [0n, 'value'] });
  });
}
