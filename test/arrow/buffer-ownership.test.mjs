import { scanArrow, scanArrowIPC } from 'iceberg-typescript/arrow';
import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { tableFromIPC } from 'apache-arrow';
import { LocalTable } from 'iceberg-typescript/table';
import { field, local, schema } from './arrow-fixture.mjs';

test(
  'Arrow returns owned integer and validity buffers across nullable Parquet pages',
  async (t) => {
    let table = await local(
      t,
      [field(1, 'id', 'int', true), field(2, 'score', 'int')],
      {
        'write.parquet.page-row-limit': '73',
        'parquet.enable.dictionary': 'false',
      },
    );
    const rows = Array.from({ length: 1_121 }, (_, id) => {
      const missing = (id >= 300 && id < 510) || (id > 130 && id % 5 === 0);
      return {
        id,
        score: missing ? null : [-2147483648, 0, 2147483647, -7][id % 4],
      };
    });
    table = await table.append(rows, { maxRowsPerFile: 566 });
    for (const batchSize of [71, 573, 4_096]) {
      const batches = await Array.fromAsync(
        scanArrow(table, { batchSize, columns: ['score', 'id'] }),
      );
      const read = batches.flatMap((batch) =>
        Array.from(batch.getChild('id'), (id, index) => ({
          id,
          score: batch.getChild('score').get(index),
        })),
      );
      assert.deepEqual(
        read.sort((a, b) => a.id - b.id),
        rows,
      );
      const nullable = batches.find(
        (batch) => batch.getChild('score').nullCount,
      );
      nullable.getChild('score').data[0].values.fill(111);
      nullable.getChild('score').data[0].nullBitmap.fill(0);
    }
    const onlyIds = await Array.fromAsync(
      scanArrow(table, { batchSize: 417, columns: ['id'] }),
    );
    const ids = onlyIds
      .flatMap((batch) => Array.from(batch.getChild('id')))
      .sort((a, b) => a - b);
    const values = onlyIds[0].getChild('id').data[0].values;
    const backing = values.buffer;
    assert.equal(backing.byteLength, values.byteLength);
    structuredClone(backing, { transfer: [backing] });
    assert.equal(values.byteLength, 0);
    const latest = await Array.fromAsync(
      scanArrow(table, { batchSize: 417, columns: ['id'] }),
    );
    assert.deepEqual(
      latest
        .flatMap((batch) => Array.from(batch.getChild('id')))
        .sort((a, b) => a - b),
      ids,
    );
    assert.deepEqual(
      ids,
      rows.map((row) => row.id),
    );

    const ipc = await tableFromIPC(
      scanArrowIPC(table, { batchSize: 417, columns: ['id', 'score'] }),
    );
    assert.deepEqual(
      Array.from(ipc.getChild('id'), (id, index) => ({
        id,
        score: ipc.getChild('score').get(index),
      })).sort((a, b) => a.id - b.id),
      rows,
    );
  },
);

test('filters nullable Parquet integer ranges across Arrow batches', async (t) => {
  let table = await local(
    t, [field(1, 'id', 'int', true), field(2, 'score', 'int')],
    { 'write.parquet.page-row-limit': '73' },
  );
  const rows = Array.from({ length: 300 }, (_, id) => ({
    id, score: id < 80 || id % 5 === 0 ? null : id % 7 - 3,
  }));
  table = await table.append(rows);
  const where = {
    op: 'and',
    predicates: [
      { op: 'gte', column: 'score', value: -1 },
      { op: 'lt', column: 'score', value: 2 },
    ],
  };
  const expected = rows
    .filter(({ score }) => score !== null && score >= -1 && score < 2)
    .map(({ id }) => id);
  for (const limit of [undefined, 19]) {
    const batches = await Array.fromAsync(
      scanArrow(table, { columns: ['id'], where, batchSize: 11, limit }),
    );
    assert.deepEqual(
      batches.flatMap((batch) => Array.from(batch.getChild('id'))),
      expected.slice(0, limit),
    );
  }
});

test(
  'single-column Arrow batches own large integer buffers and schema metadata',
  async (t) => {
    let table = await local(t, [field(1, 'id', 'int', true)], {
      'write.parquet.page-row-limit': '5100',
    });
    const rows = Array.from({ length: 10_401 }, (_, index) => ({
      id: index % 2 ? index : index - 0x80000000,
    }));
    table = await table.append(rows);
    const scan = () =>
      Array.fromAsync(scanArrow(table, { columns: ['id'], batchSize: 4200 }));

    for (let run = 0; run < 3; run++) {
      const batches = await scan();
      assert.deepEqual(
        batches.map((batch) => batch.numRows),
        [4200, 4200, 2001],
      );
      const all = batches.flatMap((batch) => Array.from(batch.getChild('id')));
      assert.deepEqual(
        all,
        rows.map((row) => row.id),
      );
      const [first, second] = batches;
      const values = first.getChild('id').data[0].values;
      assert.equal(values.buffer.byteLength, values.byteLength);
      structuredClone(values.buffer, { transfer: [values.buffer] });
      assert.equal(values.byteLength, 0);
      first.schema.metadata.set('iceberg.schema-id', 'changed');
      first.schema.fields[0].metadata.set('PARQUET:field_id', 'changed');
      assert.equal(second.schema.metadata.get('iceberg.schema-id'), '0');
      assert.equal(
        second.schema.fields[0].metadata.get('PARQUET:field_id'),
        '1',
      );
      assert.deepEqual(
        Array.from(second.getChild('id')),
        rows.slice(4200, 8400).map((row) => row.id),
      );
    }
  },
);

test(
  'aligned integer Arrow batches own their columns across repeated scans',
  async (t) => {
    const fields = [
      field(1, 'id', 'int', true),
      field(2, 'score', 'int', true),
    ];
    const created = await local(t, fields, {
      'write.parquet.page-row-limit': '16384',
      'parquet.enable.dictionary': 'false',
    });
    const rows = Array.from({ length: 16_384 }, (_, id) => ({
      id,
      score: 17 - id * 3,
    }));
    const table = await created.append(rows);
    const scan = (batchSize, columns = ['score', 'id']) =>
      Array.fromAsync(scanArrow(table, { batchSize, columns }));

    const fresh = await scan(rows.length);
    assert.deepEqual(
      fresh.map((batch) => batch.numRows),
      [rows.length],
    );
    const freshScores = fresh[0].getChild('score').data[0].values;
    assert.deepEqual(
      Array.from(freshScores),
      rows.map((row) => row.score),
    );
    structuredClone(freshScores.buffer, { transfer: [freshScores.buffer] });
    assert.equal(freshScores.byteLength, 0);
    assert.deepEqual(
      Array.from(fresh[0].getChild('id')),
      rows.map((row) => row.id),
    );

    for (let run = 0; run < 3; run++) {
      const ids = await scan(8192, ['id']);
      assert.deepEqual(
        ids.flatMap((batch) => [...batch.getChild('id')]),
        rows.map((row) => row.id),
      );
      const owned = ids[0].getChild('id').data[0].values;
      structuredClone(owned.buffer, { transfer: [owned.buffer] });
      assert.equal(owned.byteLength, 0);
      const [aligned, partial, scoresOnly] = await Promise.all([
        scan(8192),
        scan(6000),
        scan(8192, ['score']),
      ]);
      assert.deepEqual(
        aligned.map((batch) => batch.numRows),
        [8192, 8192],
      );
      assert.deepEqual(
        partial.map((batch) => batch.numRows),
        [6000, 6000, 4384],
      );
      assert.deepEqual(
        scoresOnly.flatMap((batch) => [...batch.getChild('score')]),
        rows.map((row) => row.score),
      );
      for (const batches of [aligned, partial]) {
        for (const name of ['score', 'id']) {
          assert.deepEqual(
            batches.flatMap((batch) => [...batch.getChild(name)]),
            rows.map((row) => row[name]),
          );
        }
      }
      const scores = aligned[0].getChild('score').data[0].values;
      structuredClone(scores.buffer, { transfer: [scores.buffer] });
      assert.equal(scores.byteLength, 0);
      assert.equal(aligned[0].getChild('id').get(8191), 8191);
      assert.equal(aligned[1].getChild('score').get(0), rows[8192].score);
    }
  },
);

test(
  'Arrow slices nullable Parquet dictionaries at unaligned batch boundaries',
  async (t) => {
    const batchSize = 4_097;
    const labels = ['', '雪', '🙂', 'a\0b'];
    const rows = Array.from({ length: 16_384 }, (_, id) => {
      const batch = Math.floor(id / batchSize);
      return {
        id,
        text: batch === 3 || id % 5 === 0
          ? null : `${batch}:${labels[id % labels.length]}`,
      };
    });
    const table = await (await local(
      t,
      [field(1, 'id', 'int', true), field(2, 'text', 'string')],
      { 'write.parquet.page-row-limit': '16384' },
    )).append(rows);
    const expected = rows.map(({ text }) => text);
    const options = { batchSize, columns: ['text'] };
    const batches = await Array.fromAsync(scanArrow(table, options));
    assert.equal(batches.length, 4);
    for (const [index, batch] of batches.entries()) {
      const values = expected.slice(index * batchSize, (index + 1) * batchSize);
      const vector = batch.getChild('text');
      assert.deepEqual([...vector], values);
      assert.deepEqual(
        [...vector.data[0].dictionary],
        [...new Set(values.filter((value) => value !== null))],
      );
    }
    batches[0].getChild('text').data[0].dictionary.data[0].values.fill(0);
    assert.deepEqual(
      [...batches[1].getChild('text')],
      expected.slice(batchSize, 2 * batchSize),
    );
    const ipc = await tableFromIPC(scanArrowIPC(table, options));
    assert.deepEqual([...ipc.getChild('text')], expected);
  },
);

test(
  'Arrow projects flat columns on both sides of an unselected Parquet struct',
  async (t) => {
    const table = await local(t, [
      field(1, 'id', 'int', true),
      field(2, 'detail', {
        type: 'struct',
        fields: [field(3, 'score', 'int', true), field(4, 'text', 'string')],
      }),
      field(5, 'label', 'string'),
    ]);
    const rows = Array.from({ length: 8_193 }, (_, id) => ({
      id,
      detail: id % 3 ? { score: id, text: String(id) } : null,
      label: id % 5 ? ['雪', '🙂', 'a\0b'][id % 3] : null,
    }));
    const written = await table.append(rows);
    const batches = await Array.fromAsync(scanArrow(written, {
      columns: ['label', 'id'],
      batchSize: 1_025,
      fileConcurrency: 1,
      rowGroupConcurrency: 1,
    }));
    assert.deepEqual(
      batches.flatMap((batch) => [...batch.getChild('id')]),
      rows.map(({ id }) => id),
    );
    assert.deepEqual(
      batches.flatMap((batch) => [...batch.getChild('label')]),
      rows.map(({ label }) => label),
    );
  },
);

test(
  'ORC Arrow scans keep nullable struct buffers private and apply integer ranges before projecting',
  async (t) => {
    const shape = [
      field(1, 'id', 'int', true),
      field(2, 'text', 'string'),
      field(3, 'detail', {
        type: 'struct',
        fields: [field(4, 'score', 'int', true), field(5, 'label', 'string')],
      }),
    ];
    const labels = ['', '雪', '\ufeffBOM', 'a\0b', '🙂', null];
    const rows = Array.from({ length: 519 }, (_, id) => ({
      id,
      text: labels[id % labels.length],
      detail:
        id % 5
          ? { score: id - 260, label: labels[(id + 2) % labels.length] }
          : null,
    }));
    const arrowText = (value) => value?.replace(/^\ufeff/, '') ?? null;
    const table = await (
      await local(t, shape, { 'write.format.default': 'orc' })
    ).append(rows);
    for (let pass = 0; pass < 3; pass++) {
      const batches = await Array.fromAsync(
        scanArrow(table, {
          batchSize: 65,
          arrowStringEncoding: 'utf8',
        }),
      );
      assert.deepEqual(
        batches.flatMap((batch) => Array.from(batch.getChild('text'))),
        rows.map((row) => arrowText(row.text)),
      );
      const details = batches.flatMap((batch) =>
        Array.from(
          batch.getChild('detail'),
          (detail) =>
            detail && {
              score: detail.score,
              label: detail.label,
            },
        ),
      );
      assert.deepEqual(
        details,
        rows.map(
          ({ detail }) =>
            detail && { score: detail.score, label: arrowText(detail.label) },
        ),
      );
      const textData = batches[0].getChild('text').data[0];
      const bom = textData.values.subarray(
        textData.valueOffsets[2],
        textData.valueOffsets[3],
      );
      assert.equal(Buffer.from(bom).toString('utf8'), labels[2]);
      textData.values.fill(0);
      const [scores, text] = batches[0].getChild('detail').data[0].children;
      scores.values.fill(0);
      text.values.fill(0);
    }
    const where = {
      op: 'and',
      predicates: [
        { op: 'gte', column: 'id', value: 59 },
        { op: 'lt', column: 'id', value: 174 },
      ],
    };
    const batches = await Array.fromAsync(
      scanArrow(table, { where, columns: ['text'], limit: 53, batchSize: 17 }),
    );
    assert.deepEqual(
      batches.flatMap((batch) => Array.from(batch.getChild('text'))),
      rows.slice(59, 112).map((row) => arrowText(row.text)),
    );
    assert.equal(await table.countRows({ where }), 115n);
  },
);

test(
  'keeps owned integer buffers across dense deletion masks and Arrow batches',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-arrow-integer-deletes-'));
    t.after(() => rm(dir, { recursive: true, force: true }));
    const fields = [
      field(1, 'id', 'int', true),
      field(2, 'amount', 'int', true),
    ];
    const rows = Array.from({ length: 16_384 }, (_, id) => ({
      id,
      amount: (id % 101) - 52,
    }));
    const created = await (
      await LocalTable.create(dir, schema(fields), { formatVersion: 3 })
    ).append(rows);
    const [{ file }] = await created.planFiles();
    const removed = ({ id }) => id < 2_048 || id % 2 === 0 || id >= 16_380;
    const table = await created.deletePositions(
      rows.filter(removed).map(({ id }) => ({ path: file.path, position: id })),
    );
    const expected = rows.filter((row) => !removed(row));
    for (const batchSize of [1_024, 2_459]) {
      const batches = await Array.fromAsync(
        scanArrow(table, { batchSize, columns: ['amount', 'id'] }),
      );
      assert.deepEqual(
        batches[0].schema.fields.map((column) => column.name),
        ['amount', 'id'],
      );
      assert.deepEqual(
        batches.map((batch) => batch.numRows),
        Array.from(
          { length: Math.ceil(expected.length / batchSize) },
          (_, index) =>
            Math.min(batchSize, expected.length - index * batchSize),
        ),
      );
      for (const name of ['amount', 'id']) {
        assert.deepEqual(
          batches.flatMap((batch) => Array.from(batch.getChild(name))),
          expected.map((row) => row[name]),
        );
        batches[0].getChild(name).data[0].values[0] = -1;
      }
    }
  },
);
