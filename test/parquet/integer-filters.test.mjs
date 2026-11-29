import { scanArrow } from 'iceberg-typescript/arrow';
import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { parquetFixture, parquetV1Page } from './parquet-fixtures.mjs';
import { LocalTable } from 'iceberg-typescript/table';
import { decodeParquetBatches } from '../../dist/parquet/index.js';

test('checks a date range before other Parquet filter columns', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'iceberg-staged-filters-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const schema = {
    type: 'struct',
    'schema-id': 0,
    fields: [
      { id: 1, name: 'day', type: 'date', required: false },
      { id: 2, name: 'mode', type: 'string', required: true },
      { id: 3, name: 'price', type: 'decimal(8,2)', required: false },
      { id: 4, name: 'id', type: 'int', required: true },
    ],
  };
  const samples = [
    [null, 'air', '5.00'],
    [2, 'air', null],
    [2, 'air', '5.01'],
    [3, 'road', '6.00'],
    [3, 'air', '5.00'],
    [4, 'air', '7.00'],
    [1, 'air', '8.00'],
  ];
  const rows = Array.from({ length: 49 }, (_, id) => {
    const [day, mode, price] = samples[id % samples.length];
    return { id, day, mode, price };
  });
  let table = await LocalTable.create(root, schema, {
    formatVersion: 2,
    properties: { 'write.parquet.page-row-limit': '5' },
  });
  table = await table.append(rows);
  const where = {
    op: 'and',
    predicates: [
      { op: 'and', predicates: [
        { op: 'gte', column: 'day', value: 2 },
        { op: 'lt', column: 'day', value: 4 },
      ] },
      { op: 'eq', column: 'mode', value: 'air' },
      { op: 'gte', column: 'price', value: '5.00' },
    ],
  };
  const wanted = rows.filter(({ day, mode, price }) =>
    day !== null && day >= 2 && day < 4 && mode === 'air' &&
      price !== null && Number(price) >= 5).map(({ id }) => id);
  const projected = await Array.fromAsync(
    table.scanColumns({ columns: ['id'], where, batchSize: 3 }),
  );
  assert.deepEqual(projected.flatMap(({ columns }) => columns.id), wanted);
  const counts = await Array.fromAsync(
    table.scanColumns({ columns: [], where, batchSize: 3 }),
  );
  assert.equal(
    counts.reduce((sum, batch) => sum + batch.rowCount, 0), wanted.length,
  );
  const limited = await Array.fromAsync(
    table.scanColumns({ columns: ['id'], where, limit: 2 }),
  );
  assert.deepEqual(
    limited.flatMap(({ columns }) => columns.id), wanted.slice(0, 2),
  );
});

test(
  'filters and counts signed integer ranges across batches and position deletes',
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), 'iceberg-integer-range-'));
    t.after(() => rm(root, { recursive: true, force: true }));
    const schema = {
      type: 'struct',
      'schema-id': 0,
      fields: [
        { id: 1, name: 'id', type: 'int', required: true },
        { id: 2, name: 'amount', type: 'int', required: true },
        { id: 3, name: 'optional', type: 'int', required: false },
        { id: 4, name: 'label', type: 'string', required: true },
      ],
    };
    const min = -0x80000000;
    const max = 0x7fffffff;
    const values = [min, 0, max, -2, -1, 1, 3];
    const rows = Array.from({ length: 60 }, (_, amount) => ({
      id: values[amount % values.length],
      amount,
      optional: amount % 3 === 0 ? null : amount,
      label: 'café-' + amount,
    }));
    const comparison = (op, value) => ({ op, column: 'id', value });
    const edgeValues = {
      op: 'or',
      predicates: [comparison('eq', min), comparison('eq', max)],
    };
    const filters = [
      [edgeValues, (id) => id === min || id === max],
      [{ op: 'not', predicate: edgeValues }, (id) => id !== min && id !== max],
      [comparison('eq', min), (id) => id === min],
      [comparison('eq', max), (id) => id === max],
      [comparison('gt', max), () => false],
      [comparison('lt', min), () => false],
      [
        {
          op: 'and',
          predicates: [comparison('gte', -2), comparison('lte', 1)],
        },
        (id) => id >= -2 && id <= 1,
      ],
      [
        { op: 'and', predicates: [comparison('gt', 1), comparison('lt', -1)] },
        () => false,
      ],
    ];
    for (const version of [2, 3]) {
      let table = await LocalTable.create(join(root, String(version)), schema, {
        formatVersion: version,
        properties: {
          'write.parquet.page-version': version === 2 ? 'v1' : 'v2',
          'write.parquet.page-row-limit': '6',
          'parquet.enable.dictionary': 'false',
        },
      });
      table = await table.append(rows);
      const [{ file }] = await table.planFiles();
      const deleted = new Set([0, 2, 7, 20, 58]);
      table = await table.deletePositions(
        [...deleted].map((position) => ({
          path: file.path,
          position: BigInt(position),
        })),
      );
      for (const [where, matches] of filters) {
        const expected = rows.filter(
          ({ id }, pos) => !deleted.has(pos) && matches(id),
        );
        assert.equal(await table.countRows({ where }), BigInt(expected.length));
        const options = { where, columns: ['label'], lineage: true };
        const batches = await Array.fromAsync(
          table.scanRowBatches({ ...options, batchSize: 3 }),
        );
        assert.ok(
          batches.every((batch) => batch.length > 0 && batch.length <= 3),
        );
        assert.deepEqual(
          batches.flat(),
          await Array.fromAsync(table.scan(options)),
        );
        assert.deepEqual(
          await Array.fromAsync(
            table.scanRowBatches({ ...options, limit: 2, batchSize: 3 }),
          ),
          expected.length ? [batches.flat().slice(0, 2)] : [],
        );
        for (const name of ['amount', 'optional', 'label']) {
          const batches = await Array.fromAsync(
            table.scanColumns({ where, columns: [name], batchSize: 3 }),
          );
          assert.deepEqual(
            batches.flatMap(({ columns }) => columns[name]),
            expected.map((row) => row[name]),
          );
        }
      }
    }
  },
);

test(
  'limits integer scans across identity and bucket partitions with position deletes',
  async (t) => {
    const directory = await mkdtemp(
      join(tmpdir(), 'iceberg-limited-partitions-'),
    );
    t.after(() => rm(directory, { recursive: true, force: true }));
    const schema = {
      type: 'struct',
      'schema-id': 0,
      fields: [
        { id: 1, name: 'id', type: 'int', required: true },
        { id: 2, name: 'region', type: 'int', required: false },
        { id: 3, name: 'score', type: 'int', required: true },
      ],
    };
    const rows = Array.from({ length: 273 }, (_, id) => ({
      id,
      region: id % 13 === 0 ? null : id % 3,
      score: ((id * 11) % 29) - 8,
    }));
    const region = { op: 'eq', column: 'region', value: 1 };
    const where = {
      op: 'and',
      predicates: [region, { op: 'gte', column: 'score', value: 12 }],
    };
    let table = await LocalTable.create(directory, schema, {
      formatVersion: 3,
      partitionSpec: {
        'spec-id': 0,
        fields: [
          {
            'source-id': 2,
            'field-id': 1000,
            name: 'region_value',
            transform: 'identity',
          },
        ],
      },
      properties: { 'write.parquet.page-row-limit': '11' },
    });
    table = await table.append(rows.slice(0, 210));
    const [{ file }] = await table.planFiles({ where: region });
    const deleted = new Set([3, 8, 14, 31]);
    table = await table.deletePositions(
      [...deleted].map((position) => ({
        path: file.path,
        position: BigInt(position),
      })),
    );
    table = await table.updatePartitionSpec([
      { 'source-id': 2, name: 'region_bucket', transform: 'bucket[4]' },
    ]);
    table = await table.append(rows.slice(210));
    const surviving = rows
      .slice(0, 210)
      .filter((row) => row.region === 1)
      .filter((_, index) => !deleted.has(index))
      .concat(rows.slice(210).filter((row) => row.region === 1))
      .filter((row) => row.score >= 12);
    const projected = { columns: ['id', 'score'], where, fileConcurrency: 4 };
    const reference = await Array.fromAsync(
      table.scan({ ...projected, filter: () => true }),
    );
    assert.deepEqual(
      reference.map((row) => row.id).sort((a, b) => a - b),
      surviving.map((row) => row.id),
    );
    for (const options of [
      { limit: 1, batchSize: 8 },
      { limit: 13, batchSize: 5 },
      { limit: 25, batchSize: 64 },
      { batchSize: 8 },
    ]) {
      const expected = reference.slice(0, options.limit ?? reference.length);
      const batches = await Array.fromAsync(
        scanArrow(table, { ...projected, ...options }),
      );
      assert.deepEqual(
        batches.flatMap((batch) =>
          [...batch].map((row) => ({ id: row.id, score: row.score })),
        ),
        expected,
      );
      const columns = await Array.fromAsync(
        table.scanColumns({ ...projected, ...options }),
      );
      assert.deepEqual(
        columns.flatMap((batch) => batch.columns.id),
        expected.map((row) => row.id),
      );
    }
  },
);

test(
  'searches ordered integer pages across batches and falls back for disorder and deletes',
  async (t) => {
    const root = await mkdtemp(
      join(tmpdir(), 'iceberg-ordered-parquet-integers-'),
    );
    t.after(() => rm(root, { recursive: true, force: true }));
    const definition = {
      type: 'struct',
      'schema-id': 0,
      fields: [
        { id: 1, name: 'key', type: 'int', required: true },
        { id: 2, name: 'ordinal', type: 'int', required: true },
      ],
    };
    const count = 4805;
    const where = {
      op: 'and',
      predicates: [
        { op: 'gte', column: 'key', value: -7 },
        { op: 'lte', column: 'key', value: 43 },
      ],
    };
    for (const ordered of [true, false]) {
      const rows = Array.from({ length: count }, (_, ordinal) => ({
        key: Math.floor(ordinal / 3) - 600,
        ordinal,
      }));
      rows[0].key = -0x80000000;
      rows.at(-1).key = 0x7fffffff;
      if (!ordered) {
        [rows[1779].key, rows[2399].key] = [rows[2399].key, rows[1779].key];
      }
      let table = await LocalTable.create(
        join(root, String(ordered)),
        definition,
        {
          formatVersion: 2,
          properties: {
            'write.parquet.page-row-limit': '1901',
            'parquet.enable.dictionary': 'false',
          },
        },
      );
      table = await table.append(rows);
      const check = async (expected) => {
        const options = { where, columns: ['ordinal'], batchSize: 119 };
        const batches = await Array.fromAsync(scanArrow(table, options));
        assert.deepEqual(
          batches.flatMap((batch) => Array.from(batch.getChild('ordinal'))),
          expected,
        );
        assert.equal(await table.countRows({ where }), BigInt(expected.length));
        batches[0].getChild('ordinal').data[0].values.fill(-1);
      };
      const expected = rows
        .filter((row) => row.key >= -7 && row.key <= 43)
        .map((row) => row.ordinal);
      for (let replay = 0; replay < 3; replay++) {
        await check(expected);
      }

      const lower = where.predicates[0];
      lower.value = 17;
      await check(
        rows
          .filter((row) => row.key >= 17 && row.key <= 43)
          .map((row) => row.ordinal),
      );
      Object.defineProperty(lower, 'value', {
        configurable: true,
        get: () => 31,
      });
      await check(
        rows
          .filter((row) => row.key >= 31 && row.key <= 43)
          .map((row) => row.ordinal),
      );
      Object.defineProperty(lower, 'value', {
        configurable: true,
        writable: true,
        value: -7,
      });
      await check(expected);

      const [{ file }] = await table.planFiles();
      table = await table.deletePositions([
        { path: file.path, position: BigInt(expected[5]) },
      ]);
      await check(expected.filter((_, index) => index !== 5));
    }
  },
);

test(
  'filters Parquet row pairs across different page and position-delete boundaries',
  async () => {
    const count = 4105;
    const names = ['key', '__proto__', 'amount'];
    const fields = names.map((name, index) => ({
      id: index + 1,
      name,
      type: 'int',
      required: true,
    }));
    const values = [(row) => (row % 17) - 8, (row) => -row, (row) => 3 * row];
    const bytes = parquetFixture(
      fields.map(({ id, name }) => ({
        field_1: 1,
        field_3: 0,
        field_4: name,
        field_9: id,
      })),
      names.map((name, column) => {
        const edges = [0, 17 + column, 4094 + column * 3, count];
        return {
          path: [name],
          type: 1,
          pages: edges.slice(1).map((end, page) => {
            const start = edges[page];
            const payload = Buffer.alloc((end - start) * 4);
            for (let row = start; row < end; row++) {
              payload.writeInt32LE(values[column](row), (row - start) * 4);
            }
            return parquetV1Page(payload, end - start);
          }),
        };
      }),
      count,
    );
    const [batch] = await Array.fromAsync(
      decodeParquetBatches(bytes, { type: 'struct', 'schema-id': 0, fields }),
    );
    const deleted = new Set([0, 4095, 4096, 4104]);
    const exclusions = (start, length) => {
      const mask = new Uint8Array(length);
      let matches = 0;
      for (const row of deleted) {
        if (row >= start && row < start + length) {
          mask[row - start] = 1;
          matches++;
        }
      }
      return matches ? { mask, count: matches } : undefined;
    };
    const members = new Set([-8, -5, -4, -3, 1, 2, 5, 8]);
    for (const outputs of [
      [0, 1],
      [2, 0],
      [1, 2],
    ]) {
      const selection = { index: 0, outputs, members, negated: true };
      const selected = batch.selectIntegerRows(selection, exclusions);
      assert.ok(selected);
      const expected = [];
      for (let row = 0; row < count; row++) {
        if (!deleted.has(row) && !members.has(values[0](row))) {
          expected.push(
            Object.fromEntries(
              outputs.map((column) => [names[column], values[column](row)]),
            ),
          );
        }
      }
      assert.deepEqual([...selected], expected);
      const readRows = selected.readRows();
      const actual = [];
      let done;
      do {
        const rows = [];
        done = readRows(rows, 21);
        actual.push(...rows);
      } while (!done);
      assert.deepEqual(actual, expected);
    }
  },
);
