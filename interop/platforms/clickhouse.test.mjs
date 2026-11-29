// ClickHouse scenarios C1-C5. Requires ICEBERG_CLICKHOUSE_BIN pointing at a
// `clickhouse` or `clickhouse-local` binary, version 25.4 or later.
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { join } from 'node:path';
import { describe, test } from 'node:test';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { decodeOrc } from '../../dist/entrypoints/orc.js';
import { decodeParquet } from '../../dist/entrypoints/parquet.js';
import {
  clickhouse,
  clickhouseBin,
  compareValues,
  exactLong,
  positions,
  rowsById,
  sqlString,
  temporaryDirectory,
} from './engines.mjs';

const skip =
  !clickhouseBin && 'Set ICEBERG_CLICKHOUSE_BIN to a ClickHouse binary';
const day = 86_400_000_000n;
const march1 = 19_783n * day;

function source(table) {
  return 'icebergLocal(' + sqlString(table.directory) + ')';
}

async function create(t, schema, options = {}) {
  const directory = await temporaryDirectory(t, 'iceberg-clickhouse');
  return LocalTable.create(join(directory, 'table'), schema, {
    formatVersion: 2,
    ...options,
  });
}

function byId(rows) {
  return rows.sort((left, right) =>
    compareValues(BigInt(left.id), BigInt(right.id)),
  );
}

const keyed = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'id', type: 'long', required: true },
    { id: 2, name: 'region', type: 'string', required: false },
  ],
};

describe('ClickHouse reads tables written by iceberg-typescript', {
  skip,
}, () => {
  test('C1 counts, sums and exact 64-bit values match', async (t) => {
    const created = await create(t, keyed);
    const table = await created.append([
      { id: exactLong, region: 'eu' },
      ...Array.from({ length: 999 }, (_, index) => ({
        id: BigInt(index + 1),
        region: 'us',
      })),
    ]);
    assert.deepEqual(
      await clickhouse(
        'SELECT toString(count()) AS n, toString(max(id)) AS high, ' +
          'toString(sum(id)) AS total FROM ' +
          source(table),
      ),
      [
        {
          n: '1000',
          high: String(exactLong),
          total: String(exactLong + 499_500n),
        },
      ],
    );
  });

  test('C2 partition filters return the same rows as our scan',
    async (t) => {
    const schema = {
      type: 'struct',
      'schema-id': 0,
      fields: [
        ...keyed.fields,
        { id: 3, name: 'at', type: 'timestamptz', required: true },
      ],
    };
    const partitionSpec = {
      'spec-id': 0,
      fields: [
        {
          'source-id': 2,
          'field-id': 1000,
          name: 'region',
          transform: 'identity',
        },
        { 'source-id': 3, 'field-id': 1001, name: 'at_day', transform: 'day' },
      ],
    };
    const created = await create(t, schema, { partitionSpec });
    const regions = ['ap', 'eu', 'us'];
    const table = await created.append(
      Array.from({ length: 300 }, (_, index) => ({
        id: BigInt(index),
        region: regions[index % 3],
        at: march1 + BigInt(index % 4) * day + BigInt(index) * 1_000_000n,
      })),
    );
    const expected = await rowsById(
      table.scan({
        columns: ['id'],
        where: {
          op: 'and',
          predicates: [
            { op: 'eq', column: 'region', value: 'eu' },
            { op: 'gte', column: 'at', value: march1 + day },
            { op: 'lt', column: 'at', value: march1 + 2n * day },
          ],
        },
      }),
    );
    assert.ok(expected.length > 0);
    const rows = await clickhouse(
      'SELECT toString(id) AS id FROM ' +
        source(table) +
        " WHERE region = 'eu' AND toDate(at, 'UTC') = toDate('2024-03-02')",
    );
    assert.deepEqual(
      byId(rows).map((row) => BigInt(row.id)),
      expected.map((row) => row.id),
    );
  });

  test('C3 ClickHouse applies v2 position deletes', async (t) => {
    const created = await create(t, keyed);
    const table = await created.append(
      Array.from({ length: 50 }, (_, index) => ({
        id: BigInt(index),
        region: 'eu',
      })),
    );
    const doomed = await positions(
      table.scan({
        columns: ['_file', '_pos'],
        where: { op: 'gte', column: 'id', value: 40n },
      }),
    );
    const deleted = await table.deletePositions(doomed);
    assert.equal(
      deleted.metadata.snapshots.at(-1).summary['added-position-deletes'],
      '10',
    );
    assert.deepEqual(
      await clickhouse(
        'SELECT toString(count()) AS n, toString(max(id)) AS high FROM ' +
          source(deleted),
      ),
      [{ n: '40', high: '39' }],
    );
  });

  test('C4 renamed and added columns resolve by field id', async (t) => {
    const created = await create(t, keyed);
    const seeded = await created.append([
      { id: 1n, region: 'eu' },
      { id: 2n, region: 'us' },
    ]);
    const evolved = await seeded.updateSchema((update) =>
      update.renameColumn('region', 'area').addColumn('score', 'double'),
    );
    const table = await evolved.append([{ id: 3n, area: 'eu', score: 1.5 }]);
    const rows = await clickhouse(
      'SELECT toString(id) AS id, area, score FROM ' + source(table),
    );
    assert.deepEqual(byId(rows), [
      { id: '1', area: 'eu', score: null },
      { id: '2', area: 'us', score: null },
      { id: '3', area: 'eu', score: 1.5 },
    ]);
  });
});

describe('iceberg-typescript reads files written by ClickHouse', {
  skip,
}, () => {
  test('C5 Parquet and LZ4-compressed ORC files decode exactly',
    async (t) => {
    const directory = await temporaryDirectory(t, 'iceberg-clickhouse-files');
    const schema = {
      type: 'struct',
      'schema-id': 0,
      fields: [
        { id: 1, name: 'id', type: 'long', required: false },
        { id: 2, name: 'name', type: 'string', required: false },
        { id: 3, name: 'half', type: 'double', required: false },
      ],
    };
    const nameMapping = schema.fields.map((field) => ({
      'field-id': field.id,
      names: [field.name],
    }));
    const select =
      "SELECT toInt64(number) AS id, concat('name-', toString(number)) " +
      'AS name, number / 2 AS half FROM numbers(5000)';
    const outputs = [
      ['Parquet', decodeParquet],
      ['ORC', decodeOrc],
    ];
    for (const [format, decode] of outputs) {
      const path = join(directory, 'clickhouse.' + format.toLowerCase());
      await clickhouse(
        `${select} INTO OUTFILE ${sqlString(path)} FORMAT ${format}`,
        {
          format: null,
          setup: [
            'SET output_format_parquet_string_as_string = 1',
            'SET output_format_orc_string_as_string = 1',
            "SET output_format_orc_compression_method = 'lz4'",
          ],
        },
      );
      // decodeParquet resolves to an array; decodeOrc returns an iterable.
      const rows = Array.from(
        await decode(await readFile(path), schema, { nameMapping }),
      );
      assert.equal(rows.length, 5000, format);
      assert.deepEqual(
        rows[4999],
        { id: 4999n, name: 'name-4999', half: 2499.5 },
        format,
      );
      assert.equal(
        rows.reduce((sum, row) => sum + row.id, 0n),
        12_497_500n,
        format,
      );
    }
  });
});
