import assert from 'node:assert/strict';
import { access, mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { LocalTable } from '../../dist/entrypoints/table.js';

const field = (id, name, type, required = false) => ({
  id,
  name,
  type,
  required,
});
const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    field(1, 'id', 'int', true),
    field(2, 'details', {
      type: 'struct',
      fields: [field(3, 'secret', 'string'), field(4, 'code', 'int')],
    }),
  ],
};
const policy = {
  'write.orc.column-encryption': JSON.stringify({
    provider: 0,
    keys: [
      { fieldId: 3, name: 'secret', version: 0, algorithm: 'aes-128-ctr' },
    ],
  }),
};
const row = (id) => ({ id, details: { secret: `private-${id}`, code: id } });

async function createTable(t, options) {
  const path = await mkdtemp(join(tmpdir(), 'iceberg-orc-policy-'));
  t.after(() => rm(path, { recursive: true, force: true }));
  return { path, table: await LocalTable.create(path, schema, options) };
}

test(
  'enforces the ORC policy for external data file and manifest imports',
  async (t) => {
    const { path, table: initial } = await createTable(t, { formatVersion: 2 });
    const table = await (
      await initial.append([row(1)])
    ).updateProperties(policy);
    const descriptor = {
      path: join(path, 'untrusted.orc'),
      format: 'ORC',
      recordCount: 1n,
      fileSize: 12n,
    };
    const where = { op: 'eq', column: 'id', value: 1 };
    const protectedTable = new RegExp(
      'ORC table encryption policy requires data files written by this ' +
        'table writer',
    );
    await assert.rejects(table.appendFiles([descriptor]), protectedTable);
    await assert.rejects(
      table.appendManifests([join(path, 'untrusted.avro')]),
      protectedTable,
    );
    await assert.rejects(
      table.overwriteFiles(where, [descriptor]),
      protectedTable,
    );
    assert.equal(await table.appendFiles([]), table);
    assert.equal(await table.appendManifests([]), table);
    const removed = await table.overwriteFiles(where, []);
    assert.deepEqual(await Array.fromAsync(removed.scan()), []);
  },
);

test(
  'allows public delete keys and payloads while rejecting protected columns',
  async (t) => {
    const { table: initial } = await createTable(t, { formatVersion: 2 });
    let table = await initial.append([row(1), row(2), row(3), row(4)]);
    const [{ file }] = await table.planFiles();
    table = await table.updateProperties(policy);
    const protectedColumn =
      /Cannot write protected ORC column secret \(ID 3\) in a delete file/;
    await assert.rejects(
      table.deleteEqual([['details', 'secret']], [row(1)]),
      protectedColumn,
    );
    await assert.rejects(
      table.deleteEqual(['id'], [row(1)], { payloadColumns: ['details'] }),
      protectedColumn,
    );
    await assert.rejects(
      table.deletePositions([{ path: file.path, position: 0n, row: row(1) }], {
        payloadColumns: [['details', 'secret']],
      }),
      protectedColumn,
    );

    table = await table.deletePositions(
      [{ path: file.path, position: 0n, row: row(1) }],
      {
        payloadColumns: [['details', 'code']],
      },
    );
    table = await table.deleteEqual(
      [['details', 'code']],
      [{ details: { code: 2 } }],
    );
    table = await table.deletePositions([{ path: file.path, position: 2n }]);
    assert.deepEqual(await Array.fromAsync(table.scan()), [row(4)]);
  },
);

test('allows deletion vectors under an ORC column encryption policy', async (
  t) => {
  const { table: initial } = await createTable(t, { formatVersion: 3 });
  let table = await initial.append([row(1), row(2)]);
  const [{ file }] = await table.planFiles();
  table = await table.updateProperties(policy);
  table = await table.deletePositions([{ path: file.path, position: 0n }]);
  const [{ deletes }] = await table.planFiles();
  assert.equal(deletes[0].file.format, 'PUFFIN');
  assert.deepEqual(await Array.fromAsync(table.scan()), [row(2)]);
});

test(
  'rejects publishing files written before an ORC encryption policy changed on retry',
  async (t) => {
    const { table } = await createTable(t, {
      formatVersion: 2,
      properties: {
        'commit.retry.num-retries': '1',
        'commit.retry.min-wait-ms': '0',
      },
    });
    let output;
    await assert.rejects(
      table.append([row(1)], {
        async onProgress(progress) {
          if (output || progress.phase !== 'file') {
            return;
          }
          output = progress.path;
          await table.updateProperties(policy);
        },
      }),
      /ORC table encryption policy changed during append/,
    );
    assert.ok(output);
    await assert.rejects(access(new URL(output)), { code: 'ENOENT' });
    assert.deepEqual(await Array.fromAsync((await table.refresh()).scan()), []);
  },
);
