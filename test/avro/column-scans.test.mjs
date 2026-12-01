import { scanArrow } from 'iceberg-typescript/arrow';
import assert from 'node:assert/strict';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';
import { IcebergTable } from 'iceberg-typescript';
import { LocalTable } from 'iceberg-typescript/table';
import { encodeRows } from '../../dist/avro/index.js';
import { schema } from './range-fixture.mjs';

test(
  'filters flat Avro integers before projecting rows and honors position deletes',
  async (t) => {
    const directory = await mkdtemp(join(tmpdir(), 'iceberg-avro-integers-'));
    t.after(() => rm(directory, { recursive: true, force: true }));
    const integers = {
      ...schema,
      fields: schema.fields.map((field) => ({ ...field, type: 'int' })),
    };
    let table = await LocalTable.create(directory, integers, {
      formatVersion: 3,
    });
    const rows = [
      { id: -2147483648, value: 2147483647 },
      { id: -64, value: -2147483648 },
      { id: -1, value: 1 },
      { id: 0, value: -65 },
      { id: 64, value: -1 },
      { id: 2147483647, value: 0 },
    ];
    table = await table.append(rows, { format: 'avro' });
    const [{ file }] = await table.planFiles();
    table = await table.deletePositions([{ path: file.path, position: 2n }]);
    assert.deepEqual(
      await Array.fromAsync(table.scan()),
      rows.filter(({ id }) => id !== -1),
    );
    const where = {
      op: 'and',
      predicates: [
        { op: 'gte', column: 'id', value: -64 },
        { op: 'lt', column: 'id', value: 2147483647 },
      ],
    };
    const options = { where, columns: ['value'], batchSize: 2 };
    const expected = [rows[1], rows[3], rows[4]].map(({ value }) => ({
      value,
    }));
    assert.deepEqual(await Array.fromAsync(table.scan(options)), expected);
    assert.deepEqual(
      await Array.fromAsync(table.scanRowBatches({ ...options, limit: 2 })),
      [expected.slice(0, 2)],
    );
    assert.deepEqual(await Array.fromAsync(table.scanColumns(options)), [
      { rowCount: 2, columns: { value: [-2147483648, -65] } },
      { rowCount: 1, columns: { value: [-1] } },
    ]);
    assert.equal(await table.countRows({ where }), 3n);
  },
);

test(
  'Avro Arrow reads keep UTF-8 and nullable integers private across block boundaries',
  async (t) => {
    const directory = await mkdtemp(join(tmpdir(), 'iceberg-avro-arrow-'));
    t.after(() => rm(directory, { recursive: true, force: true }));
    const fields = [
      { id: 1, name: 'id', type: 'int', required: true },
      { id: 2, name: 'text', type: 'string', required: false },
      { id: 3, name: 'rank', type: 'int', required: false },
    ];
    const labels = [null, '', '\ufeffBOM', 'a\0b', '雪', '🙂'.repeat(33)];
    const rows = Array.from({ length: 2197 }, (_, id) => ({
      id,
      text: labels[id % labels.length],
      rank: id % 7 ? id - 1100 : null,
    }));
    const created = await LocalTable.create(directory, { ...schema, fields });
    const table = await created.append(rows, { format: 'avro' });
    const options = {
      batchSize: 97,
      columns: ['rank', 'text', 'id'],
      arrowStringEncoding: 'utf8',
    };
    for (let scan = 0; scan < 3; scan++) {
      const batches = await Array.fromAsync(scanArrow(table, options));
      assert.deepEqual(
        batches[0].schema.fields.map((field) => field.name),
        options.columns,
      );
      assert.deepEqual(
        batches.flatMap((batch) => Array.from(batch.getChild('id'))),
        rows.map((row) => row.id),
      );
      assert.deepEqual(
        batches.flatMap((batch) => Array.from(batch.getChild('rank'))),
        rows.map((row) => row.rank),
      );
      assert.deepEqual(
        batches.flatMap((batch) => Array.from(batch.getChild('text'))),
        rows.map((row) => row.text?.replace(/^\ufeff/, '') ?? null),
      );
      const { values, valueOffsets, nullBitmap } =
        batches[0].getChild('text').data[0];
      assert.equal(
        Buffer.from(
          values.subarray(valueOffsets[2], valueOffsets[3]),
        ).toString(),
        labels[2],
      );
      values.fill(0);
      valueOffsets.fill(0);
      nullBitmap.fill(0);
      batches[0].getChild('rank').data[0].values.fill(0);
    }

    const where = { op: 'gte', column: 'id', value: 1009 };
    const filter = { ...options, where, limit: 13 };
    const selected = await Array.fromAsync(scanArrow(table, filter));
    const columns = await Array.fromAsync(table.scanColumns(filter));
    assert.deepEqual(
      selected.map((batch) => batch.numRows),
      [13],
    );
    assert.deepEqual(
      Array.from(selected[0].getChild('id')),
      rows.slice(1009, 1022).map((row) => row.id),
    );
    assert.deepEqual(
      columns.map((batch) => batch.rowCount),
      [13],
    );
  },
);

test('Avro Arrow repairs invalid UTF-8 separately within each value', async (
  t) => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-avro-invalid-text-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const fields = [{ id: 1, name: 'text', type: 'string', required: true }];
  const created = await LocalTable.create(
    directory,
    { ...schema, fields },
    { properties: { 'write.avro.compression-codec': 'uncompressed' } },
  );
  const rows = [{ text: 'broken-tail*' }, { text: '*broken-head' }];
  const table = await created.append(rows, { format: 'avro' });
  const [{ file }] = await table.planFiles();
  const path = fileURLToPath(file.path);
  const bytes = await readFile(path);
  const tail = bytes.indexOf(rows[0].text);
  const head = bytes.indexOf(rows[1].text);
  assert.ok(tail >= 0 && head >= 0);
  // Together the two modified bytes would form a valid UTF-8 character.
  bytes[tail + rows[0].text.length - 1] = 0xc2;
  bytes[head] = 0x80;
  await writeFile(path, bytes);
  const expected = ['broken-tail\ufffd', '\ufffdbroken-head'];
  assert.deepEqual(
    (await Array.fromAsync(table.scan())).map((row) => row.text),
    expected,
  );
  const [batch] = await Array.fromAsync(scanArrow(table, { batchSize: 2 }));
  assert.deepEqual(Array.from(batch.getChild('text')), expected);
});

test('scans mixed Avro integers with exact signed 64-bit values', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'iceberg-avro-longs-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const integers = {
    ...schema,
    fields: [
      { ...schema.fields[0], type: 'int' },
      { ...schema.fields[1], type: 'long' },
    ],
  };
  let table = await LocalTable.create(directory, integers, {
    formatVersion: 3,
  });
  const rows = [
    -9223372036854775808n,
    -9007199254740993n,
    -1n,
    0n,
    9007199254740993n,
    9223372036854775807n,
  ].map((value, id) => ({ id, value }));
  table = await table.append(rows, { format: 'avro' });
  assert.deepEqual(await Array.fromAsync(table.scan()), rows);
  const reopened = await IcebergTable.fromMetadata(table.metadataLocation);
  assert.deepEqual(
    await Array.fromAsync(reopened.scan({ limit: 1 })),
    rows.slice(0, 1),
  );
  assert.deepEqual(await Array.fromAsync(reopened.scan()), rows);
  const reordered = await Array.fromAsync(
    table.scan({ columns: ['value', 'id'] }),
  );
  assert.deepEqual(reordered, rows);
  assert.deepEqual(Object.keys(reordered[0]), ['value', 'id']);
  reordered[0].id = -1;
  reordered[0].value = -2n;
  assert.deepEqual(
    await Array.fromAsync(reopened.scan({ columns: ['value'] })),
    rows.map(({ value }) => ({ value })),
  );
  const [batch] = await Array.fromAsync(reopened.scanColumns());
  assert.deepEqual(batch, {
    rowCount: rows.length,
    columns: {
      id: rows.map(({ id }) => id),
      value: rows.map(({ value }) => value),
    },
  });
  batch.columns.value[0] = -3n;
  assert.deepEqual(await Array.fromAsync(table.scanRowBatches()), [rows]);
  const where = {
    op: 'in',
    column: 'value',
    values: [rows[0].value, rows[4].value, rows[5].value],
  };
  const [{ file }] = await table.planFiles();
  table = await table.deletePositions([{ path: file.path, position: 4n }]);
  assert.deepEqual(await Array.fromAsync(table.scan({ where })), [
    rows[0],
    rows[5],
  ]);
  assert.deepEqual(
    await Array.fromAsync(table.scanColumns({ where, columns: ['value'] })),
    [{ rowCount: 2, columns: { value: [rows[0].value, rows[5].value] } }],
  );
  assert.equal(await table.countRows({ where }), 2n);

  const changed = [{ ...rows[0], id: 7 }, ...rows.slice(1)];
  const replacement = encodeRows(integers, changed);
  assert.equal(BigInt(replacement.length), file.fileSize);
  await writeFile(fileURLToPath(file.path), replacement);
  assert.deepEqual(await Array.fromAsync(reopened.scan()), changed);
});

test(
  'projects nullable Avro structs and copied binary values in row and column scans',
  async (t) => {
    const directory = await mkdtemp(
      join(tmpdir(), 'iceberg-avro-scalar-records-'),
    );
    t.after(() => rm(directory, { recursive: true, force: true }));
    const mixed = {
      type: 'struct',
      'schema-id': 0,
      fields: [
        { id: 1, name: 'id', type: 'int', required: true },
        {
          id: 2,
          name: 'detail',
          required: false,
          type: {
            type: 'struct',
            fields: [
              { id: 3, name: 'label', type: 'string', required: false },
              { id: 4, name: 'active', type: 'boolean', required: true },
            ],
          },
        },
        { id: 5, name: 'payload', type: 'binary', required: true },
        { id: 6, name: 'score', type: 'double', required: true },
        { id: 7, name: 'rank', type: 'int', required: true },
        { id: 8, name: 'message', type: 'string', required: true },
        { id: 9, name: 'note', type: 'string', required: true },
      ],
    };
    const rows = [
      {
        id: 1,
        detail: { label: '雪', active: true },
        payload: Buffer.from([1, 2]),
        score: -0,
        rank: -2_147_483_648,
        message: '',
        note: '\uFEFF雪',
      },
      {
        id: 2,
        detail: null,
        payload: Buffer.alloc(70_000, 3),
        score: 2.5,
        rank: 2_147_483_647,
        message: '𝄞music',
        note: '',
      },
      {
        id: 3,
        detail: { label: null, active: false },
        payload: Buffer.from([5, 6]),
        score: 1.25,
        rank: -60_000,
        message: 'hello',
        note: '𠮷',
      },
    ];
    let table = await LocalTable.create(directory, mixed, { formatVersion: 2 });
    table = await table.append(rows, { format: 'avro' });
    assert.deepEqual(await Array.fromAsync(table.scan()), rows);
    const wideColumns = [
      'note',
      'score',
      'rank',
      'detail.active',
      'detail.label',
      'payload',
      'id',
    ];
    const reopened = await IcebergTable.fromMetadata(table.metadataLocation);
    assert.deepEqual(
      await Array.fromAsync(reopened.scan({ columns: wideColumns })),
      rows.map(({ message: _message, ...row }) => row),
    );
    const withoutNote = ['message', ...wideColumns.slice(1)];
    assert.deepEqual(
      await Array.fromAsync(table.scan({ columns: withoutNote })),
      rows.map(({ note: _note, ...row }) => row),
    );
    const allColumns = ['message', ...wideColumns];
    const reordered = await Array.fromAsync(
      table.scan({ columns: allColumns }),
    );
    assert.deepEqual(reordered, rows);
    assert.deepEqual(Object.keys(reordered[0]), [
      'message',
      'note',
      'score',
      'rank',
      'detail',
      'payload',
      'id',
    ]);
    assert.deepEqual(Object.keys(reordered[0].detail), ['active', 'label']);
    reordered[0].payload[0] = 255;
    reordered[0].note = 'changed';
    assert.deepEqual(
      await Array.fromAsync(table.scan({ columns: allColumns })),
      rows,
    );
    const where = { op: 'in', column: 'id', values: [1, 3] };
    const options = {
      where,
      columns: ['payload', 'detail.label'],
      batchSize: 2,
    };
    const expected = [
      { payload: rows[0].payload, detail: { label: '雪' } },
      { payload: rows[2].payload, detail: { label: null } },
    ];
    const selected = await Array.fromAsync(table.scan(options));
    assert.deepEqual(selected, expected);
    assert.deepEqual(
      Object.keys(selected[0]),
      options.columns.map((column) => column.split('.')[0]),
    );
    selected[0].payload[0] = 255;
    assert.deepEqual(
      await Array.fromAsync(table.scanRowBatches({ ...options, limit: 1 })),
      [expected.slice(0, 1)],
    );
    assert.deepEqual(await Array.fromAsync(table.scanColumns(options)), [
      {
        rowCount: 2,
        columns: {
          payload: expected.map((row) => row.payload),
          detail: expected.map((row) => row.detail),
        },
      },
    ]);
    const [{ file }] = await table.planFiles();
    table = await table.deletePositions([{ path: file.path, position: 0n }]);
    assert.deepEqual(
      await Array.fromAsync(table.scan(options)),
      expected.slice(1),
    );
    assert.deepEqual(await Array.fromAsync(table.scanColumns(options)), [
      {
        rowCount: 1,
        columns: {
          payload: [expected[1].payload],
          detail: [expected[1].detail],
        },
      },
    ]);
  },
);
