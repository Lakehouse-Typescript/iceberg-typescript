import assert from 'node:assert/strict';
import { mkdtemp, readdir, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { decodeSingleValue, fileMetricsWriter }
  from '../../dist/metrics/index.js';
import { FlatParquetRows } from '../../dist/parquet/write/column/flat-rows.js';
import { sorted } from './write-snapshot-fixture.mjs';

test(
  'packed integer buffers preserve earlier values when restoring defaults or growing',
  () => {
    const schema = {
      type: 'struct',
      'schema-id': 0,
      fields: [
        { id: 1, name: 'id', type: 'int', required: true },
        {
          id: 2,
          name: 'value',
          type: 'int',
          required: true,
          'write-default': 9,
        },
      ],
    };
    const inputs = [
      { id: -3, value: 12 },
      { id: 7, value: -20 },
    ];
    const packed = FlatParquetRows.forSchema(schema, 4);
    packed.push(inputs[0], false);
    packed.appendArray(inputs, 1, 10, Infinity, () => true);
    assert.deepEqual(
      packed.writableIntegerColumns.map((column) => column.length),
      [inputs.length, inputs.length],
    );
    assert.deepEqual(packed.column('id'), Int32Array.of(-3, 7));
    assert.deepEqual(packed.slice(1, 2).column('value'), Int32Array.of(-20));
    packed.clear(true);
    let reads = 0;
    const changed = {
      get id() {
        reads++;
        delete this.value;
        return 14;
      },
      value: 3,
    };
    packed.appendArray(
      [...inputs, changed, { id: 21, value: 99 }],
      0,
      10,
      Infinity,
      () => true,
    );
    assert.equal(reads, 1);
    assert.deepEqual(packed.column('id'), [-3, 7, 14, 21]);
    assert.deepEqual(packed.column('value'), [12, -20, 9, 99]);

    const grown = FlatParquetRows.forSchema(schema, 2);
    grown.appendArray(
      [...inputs, { id: 31, value: 45 }],
      0,
      10,
      Infinity,
      () => true,
    );
    assert.deepEqual(grown.column('id'), [-3, 7, 31]);
    assert.deepEqual(grown.column('value'), [12, -20, 45]);

    const extending = [
      {
        get id() {
          extending.push({ id: 31, value: 45 });
          return -3;
        },
        value: 12,
      },
      inputs[1],
    ];
    const partial = FlatParquetRows.forSchema(schema, 4);
    const run = partial.appendArray(extending, 0, 10, Infinity, () => true);
    assert.equal(run.next, 3);
    assert.deepEqual(partial.column('id'), [-3, 7, 31]);
    assert.deepEqual(partial.column('value'), [12, -20, 45]);
  },
);

test(
  'flat Parquet appends keep snapshots, defaults and exact metrics across file-size retries',
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), 'iceberg-flat-parquet-'));
    t.after(() => rm(root, { recursive: true, force: true }));
    const shape = {
      type: 'struct',
      'schema-id': 0,
      fields: [
        { id: 1, name: 'id', type: 'int', required: true },
        {
          id: 2,
          name: 'count',
          type: 'long',
          required: true,
          'initial-default': 42n,
          'write-default': 42n,
        },
        {
          id: 3,
          name: 'text',
          type: 'string',
          required: false,
          'initial-default': 'default',
          'write-default': 'default',
        },
        { id: 4, name: 'score', type: 'double', required: false },
      ],
    };
    const properties = {
      'write.target-file-size-bytes': '1200',
      'write.parquet.compression-codec': 'uncompressed',
      'parquet.enable.dictionary': 'false',
      'write.metadata.metrics.default': 'full',
    };
    const expected = Array.from({ length: 42 }, (_, id) => ({
      id,
      count: id % 2 ? BigInt(id) : 42n,
      text: (() => {
        if (id % 3 === 0) {
          return 'default';
        }
        if (id % 3 === 1) {
          return null;
        }
        return '🌲'.repeat(40) + id;
      })(),
      score: [Number.NaN, -0, 0, null, 1][id % 5],
    }));
    let textReads = 0;
    async function* input() {
      const row = {};
      for (const { id, count, score, text } of expected) {
        row.id = id;
        row.score = score;
        if (id % 2) {
          row.count = Number(count);
        } else {
          delete row.count;
        }
        if (id % 3) {
          Object.defineProperty(row, 'text', {
            configurable: true,
            enumerable: true,
            get() {
              textReads++;
              return text ?? undefined;
            },
          });
        } else {
          delete row.text;
        }
        yield row;
      }
    }
    const created = await LocalTable.create(join(root, 'valid'), shape, {
      formatVersion: 3,
      properties,
    });
    const table = await created.append(input());
    assert.equal(textReads, 28);
    assert.deepEqual(sorted(await Array.fromAsync(table.scan())), expected);
    const measure = fileMetricsWriter(shape, properties, undefined, {
      format: 'parquet',
    });
    const files = (await table.planFiles()).map(({ file }) => file);
    assert.ok(files.length > 1);
    for (const file of files) {
      const {
        columnSizes,
        valueCounts,
        nullCounts,
        nanCounts,
        lowerBounds,
        upperBounds,
      } = file;
      const first = decodeSingleValue('int', lowerBounds.get(1));
      const last = first + Number(file.recordCount);
      assert.ok(file.fileSize <= 1200n);
      const expectedMetrics = measure(expected.slice(first, last), columnSizes);
      assert.deepEqual(
        { valueCounts, nullCounts, nanCounts },
        {
          valueCounts: expectedMetrics.valueCounts,
          nullCounts: expectedMetrics.nullCounts,
          nanCounts: expectedMetrics.nanCounts,
        },
      );
      for (const [actual, known] of [
        [lowerBounds, expectedMetrics.lowerBounds],
        [upperBounds, expectedMetrics.upperBounds],
      ]) {
        const normalize = (map) =>
          Array.from(map, ([id, value]) => [id, Buffer.from(value)]);
        assert.deepEqual(normalize(actual), normalize(known));
      }
    }

    const badPath = join(root, 'invalid');
    const empty = await LocalTable.create(badPath, shape, { formatVersion: 3 });
    await assert.rejects(
      empty.append([{ id: 1 }, { id: 2, extra: true }], { maxRowsPerFile: 1 }),
      /Unknown field extra/,
    );
    assert.deepEqual(await readdir(join(badPath, 'data')), []);
    assert.equal(await empty.countRows(), 0n);
  },
);

test(
  'flat Parquet appends preserve getter order and apply defaults after a property is removed',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-flat-parquet-getters-'));
    t.after(() => rm(dir, { recursive: true, force: true }));
    const schema = {
      type: 'struct',
      'schema-id': 0,
      fields: [
        { id: 1, name: 'id', type: 'int', required: true },
        {
          id: 2,
          name: 'label',
          type: 'string',
          required: true,
          'initial-default': 'default',
          'write-default': 'default',
        },
      ],
    };
    const empty = await LocalTable.create(dir, schema, { formatVersion: 3 });
    const reads = [];
    const table = await empty.append([
      {
        get id() {
          reads.push('id');
          delete this.label;
          return -0;
        },
        get label() {
          throw new Error('Removed getter was read');
        },
      },
      {
        get id() {
          reads.push('id');
          return 2;
        },
        get label() {
          reads.push('label');
          return '雪';
        },
      },
      { label: 'other order', id: 3 },
    ]);
    assert.deepEqual(reads, ['id', 'id', 'label']);
    assert.deepEqual(sorted(await Array.fromAsync(table.scan())), [
      { id: 0, label: 'default' },
      { id: 2, label: '雪' },
      { id: 3, label: 'other order' },
    ]);

    reads.length = 0;
    await assert.rejects(
      table.append([
        {
          get id() {
            reads.push('id');
            return {
              get nested() {
                reads.push('nested');
                return 7;
              },
            };
          },
          get label() {
            reads.push('label');
            return 'valid';
          },
        },
      ]),
      /Expected safe integer for int/,
    );
    assert.deepEqual(reads, ['id', 'nested', 'label']);
    await assert.rejects(
      table.append([
        { id: 4, label: String.fromCharCode(0xd800) },
        { id: 5, label: 'valid', extra: true },
      ]),
      /unpaired surrogate/,
    );
    assert.equal(await (await table.refresh()).countRows(), 3n);
  },
);

test(
  'large flat Parquet appends trim reserved columns and keep defaults across buffers',
  async (t) => {
    const directory = await mkdtemp(
      join(tmpdir(), 'iceberg-reserved-columns-'),
    );
    t.after(() => rm(directory, { recursive: true, force: true }));
    const schema = {
      type: 'struct',
      'schema-id': 0,
      fields: [
        { id: 1, name: 'id', type: 'int', required: true },
        {
          id: 2,
          name: 'label',
          type: 'string',
          required: true,
          'initial-default': 'fallback',
          'write-default': 'fallback',
        },
        {
          id: 3,
          name: 'score',
          type: 'int',
          required: true,
          'initial-default': 7,
          'write-default': 7,
        },
        { id: 4, name: 'active', type: 'boolean', required: false },
      ],
    };
    const rows = Array.from({ length: 100_027 }, (_, id) => ({
      id,
      label: 'row-' + (id % 13),
      score: id,
      active: true,
    }));
    const expected = rows.map((row) => ({ ...row }));
    let getterReads = 0;
    for (const index of [23, 100_003]) {
      rows[index] = {
        get id() {
          getterReads++;
          delete this.label;
          delete this.score;
          delete this.active;
          return index;
        },
        get label() {
          throw new Error('Removed getter was read');
        },
        get score() {
          throw new Error('Removed integer getter was read');
        },
        get active() {
          throw new Error('Removed boolean getter was read');
        },
      };
      expected[index] = {
        id: index,
        label: 'fallback',
        score: 7,
        active: null,
      };
    }
    let arrayReads = 0;
    Object.defineProperty(rows, '100006', {
      get() {
        arrayReads++;
        return { label: 'other order', id: 100_006 };
      },
    });
    expected[100_006] = {
      id: 100_006,
      label: 'other order',
      score: 7,
      active: null,
    };
    rows[100_018] = {
      // Keep the thenable at its original physical position.
      // oxlint-disable-next-line unicorn/no-thenable
      then(resolve) {
        resolve({ id: 100_018, label: 'thenable' });
      },
    };
    expected[100_018] = {
      id: 100_018,
      label: 'thenable',
      score: 7,
      active: null,
    };
    const base = await LocalTable.create(directory, schema, {
      formatVersion: 3,
    });
    const table = await base.append(rows);
    assert.equal(getterReads, 2);
    assert.equal(arrayReads, 1);
    assert.equal(await table.countRows(), BigInt(rows.length));
    assert.deepEqual(sorted(await Array.fromAsync(table.scan())), expected);
  },
);
