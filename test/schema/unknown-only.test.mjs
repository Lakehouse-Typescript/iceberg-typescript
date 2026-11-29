import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { LocalTable } from 'iceberg-typescript/table';

test('uses Avro or ORC for schemas without known data fields', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-unknown-only-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const future = { id: 2, name: 'future', type: 'unknown', required: false };
  const struct = {
    id: 1,
    name: 'item',
    type: { type: 'struct', fields: [future] },
    required: false,
  };
  const list = {
    id: 1,
    name: 'items',
    type: {
      type: 'list', 'element-id': 2,
      'element-required': false, element: 'unknown',
    },
    required: false,
  };
  for (const [name, field, rows, formatError] of [
    ['flat', future, [{ future: null }, { future: null }], /physical column/],
    ['nested', struct, [{ item: null }, { item: { future: null } }],
      /physical column/],
    ['list', list, [{ items: null }, { items: [] }, { items: [null, null] }],
      /unknown list elements/],
  ]) {
    const formats = [undefined, 'avro', ...(name === 'list' ? [] : ['orc'])];
    for (const format of formats) {
      const path = join(root, name, format ?? 'auto');
      const table = await LocalTable.create(path, {
        type: 'struct', 'schema-id': 0, fields: [field],
      }, { formatVersion: 3 });
      await assert.rejects(table.append(rows, { format: 'parquet' }), {
        icebergCode: 'UNSUPPORTED_FEATURE',
        message: formatError,
      });
      const appended = await table.append(rows, { format });
      assert.deepEqual(await Array.fromAsync(appended.scan()), rows);
      const [task] = await appended.planFiles();
      assert.equal(task.file.format, (format ?? 'avro').toUpperCase());
    }
  }
  const configured = await LocalTable.create(join(root, 'configured'), {
    type: 'struct', 'schema-id': 0, fields: [list],
  }, { formatVersion: 3, properties: { 'write.format.default': 'parquet' } });
  await assert.rejects(configured.append([{ items: [null] }]), {
    icebergCode: 'UNSUPPORTED_FEATURE', message: /unknown list elements/,
  });
  const overridden = await configured.append([{ items: [null] }], {
    format: 'avro',
  });
  const [task] = await overridden.planFiles();
  assert.equal(task.file.format, 'AVRO');
});
