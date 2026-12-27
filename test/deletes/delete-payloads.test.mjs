import assert from 'node:assert/strict';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { localFileIO } from '../../dist/entrypoints/storage.js';
import { stringifyIcebergJson } from '../../dist/index.js';
import { readPositionDeleteRecords } from '../../dist/write/delete/payload.js';
import { POSITION_DELETE_ROW_ID } from '../../dist/scan/deletes.js';
import { readRows } from '../../dist/io/read/data-file.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'id', type: 'int', required: true },
    {
      id: 2,
      name: 'detail',
      type: {
        type: 'struct',
        fields: [
          { id: 3, name: 'label', type: 'string', required: false },
          { id: 4, name: 'note', type: 'string', required: false },
        ],
      },
      required: false,
    },
  ],
};
const rows = [1, 2, 3, 4, 5].map((id) => ({
  id,
  detail: { label: `item-${id}`, note: 'note' },
}));
const ids = async (table) =>
  (await Array.fromAsync(table.scan()))
    .map((row) => row.id)
    .sort((a, b) => a - b);

async function tableFor(t, formatVersion, properties) {
  const path = await mkdtemp(join(tmpdir(), 'iceberg-delete-payloads-'));
  t.after(() => rm(path, { recursive: true, force: true }));
  const table = await LocalTable.create(path, schema, {
    formatVersion,
    properties,
  });
  return table.append(rows);
}

for (const format of ['avro', 'parquet', 'orc']) {
  test(`writes and retains v2 position delete row payloads in ${format}`,
    async (t) => {
    let table = await tableFor(
      t,
      2,
      format === 'orc' ? { 'write.delete.format.default': 'orc' } : undefined,
    );
    const [task] = await table.planFiles();
    const { path } = task.file;
    await assert.rejects(
      table.deletePositions([{ path, position: 0n }], {
        format,
        payloadColumns: ['detail.label'],
      }),
      /delete payload/,
    );
    await assert.rejects(
      table.deletePositions([{ path, position: 0n, row: rows[0] }], { format }),
      /require payloadColumns/,
    );
    const payloadColumns = [['detail', 'label']];
    const pending = table.deletePositions(
      [
        { path, position: 1n, row: rows[1] },
        { path, position: 0n, row: rows[0] },
      ],
      {
        format,
        payloadColumns,
      },
    );
    payloadColumns[0][1] = 'note';
    table = await pending;
    const first = (await table.planFiles())[0].deletes[0].file;
    assert.equal(first.format, format.toUpperCase());
    const [metadata] = await Array.fromAsync(
      table.scanMetadata('delete_files'),
    );
    assert.equal(metadata.value_counts.get(3), 2n);
    const input = await readPositionDeleteRecords(
      localFileIO,
      first,
      table.metadata,
    );
    assert.deepEqual(
      input.fields[0].type.fields.map((field) => field.id),
      [3],
    );
    assert.deepEqual(input.records, [
      { path, position: 0n, payload: { detail: { label: 'item-1' } } },
      { path, position: 1n, payload: { detail: { label: 'item-2' } } },
    ]);
    let payloadGuard;
    for await (const _ of readRows(
      localFileIO,
      first,
      { ...schema, fields: [] },
      {
        validateStoredSchema(hasField) {
          payloadGuard = hasField([POSITION_DELETE_ROW_ID, 2, 3]);
        },
      },
    )) {
      /* The physical field IDs determine the payload projection. */
    }
    assert.equal(payloadGuard, true);

    table = await table.deletePositions([{ path, position: 2n }], { format });
    table = await table.deletePositions(
      [{ path, position: 3n, row: rows[3] }],
      { format, payloadColumns: ['id'] },
    );
    table = await table.rewritePositionDeleteFiles({
      selection: { rewriteAll: true },
    });
    assert.deepEqual(await ids(table), [5]);
    const rewritten = (await table.planFiles())[0].deletes.map(
      (item) => item.file,
    );
    assert.equal(rewritten.length, 3);
    assert.ok(
      rewritten.every(
        (file) =>
          file.path !== first.path &&
          file.format === (format === 'orc' ? 'ORC' : 'PARQUET'),
      ),
    );
    const contents = (
      await Promise.all(
        rewritten.map((file) =>
          readPositionDeleteRecords(localFileIO, file, table.metadata),
        ),
      )
    )
      .flatMap((file) => file.records)
      .sort((a, b) => Number(a.position - b.position));
    assert.deepEqual(contents, [
      ...input.records,
      { path, position: 2n, payload: undefined },
      { path, position: 3n, payload: { id: 4 } },
    ]);
  });
}

for (const formatVersion of [2, 3]) {
  test(`keeps v${formatVersion
    } equality payload columns outside the equality key`, async (t) => {
    let table = await tableFor(t, formatVersion);
    await assert.rejects(
      table.deleteEqual(['id'], [{ id: 1, detail: {} }], {
        payloadColumns: ['detail.label'],
      }),
      /Missing delete payload value/,
    );
    const keys = [['id']];
    const payloadColumns = [['detail', 'label']];
    const pending = table.deleteEqual(
      keys,
      [{ id: 1, detail: { label: 'recorded payload' } }],
      { payloadColumns },
    );
    keys[0].splice(0, 1, 'detail', 'label');
    payloadColumns[0][1] = 'note';
    table = await pending;
    assert.deepEqual(await ids(table), [2, 3, 4, 5]);
    const file = (await table.planFiles())[0].deletes[0].file;
    assert.deepEqual(file.equalityIds, [1]);
    assert.equal(file.valueCounts.get(3), 1n);
    const [record] = await Array.fromAsync(readRows(localFileIO, file, schema));
    assert.deepEqual(record, {
      id: 1,
      detail: { label: 'recorded payload', note: null },
    });
  });
}

test('v3 position delete APIs reject row payloads', async (t) => {
  const table = await tableFor(t, 3);
  const [task] = await table.planFiles();
  await assert.rejects(
    table.deletePositions(
      [{ path: task.file.path, position: 0n, row: rows[0] }],
      { payloadColumns: ['id'] },
    ),
    /require Iceberg v2/,
  );
  assert.deepEqual(await ids(table), [1, 2, 3, 4, 5]);
});

test(
  'retains nested v2 position payload values after the table schema expires',
  async (t) => {
    let table = await tableFor(t, 2);
    const [
      {
        file: { path },
      },
    ] = await table.planFiles();
    table = await table.deletePositions(
      [{ path, position: 0n, row: rows[0] }],
      {
        format: 'avro',
        payloadColumns: ['detail.label'],
      },
    );
    table = await table.updateSchema({ ...schema, fields: [schema.fields[0]] });
    table = await table.append([{ id: 6 }]);
    table = await table.expireSnapshots({
      olderThan: Number.MAX_SAFE_INTEGER,
      retainLast: 1,
    });
    const state = structuredClone(table.metadata);
    state.schemas = state.schemas.filter(
      (item) => item['schema-id'] === state['current-schema-id'],
    );
    await writeFile(
      new URL(table.metadataLocation),
      stringifyIcebergJson(state),
    );
    table = await LocalTable.open(table.directory);
    const options = { selection: { rewriteAll: true } };
    for (const _ of [0, 1]) {
      table = await table.rewritePositionDeleteFiles(options);
      const { file } = (await table.planFiles()).find(
        (task) => task.file.path === path,
      ).deletes[0];
      const { records } = await readPositionDeleteRecords(
        localFileIO,
        file,
        table.metadata,
      );
      assert.deepEqual(records, [
        { path, position: 0n, payload: { detail: { label: 'item-1' } } },
      ]);
    }
    assert.deepEqual(await ids(table), [2, 3, 4, 5, 6]);
  },
);
