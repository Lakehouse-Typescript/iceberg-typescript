// DuckDB scenarios K1-K5. Requires ICEBERG_DUCKDB_BIN (DuckDB CLI 1.4+ with
// network access to install the iceberg extension on first use).
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { join } from 'node:path';
import { describe, test } from 'node:test';
import { LocalTable, describeDataFile } from '../../dist/entrypoints/table.js';
import { decodeParquet } from '../../dist/entrypoints/parquet.js';
import { localFileIO } from '../../dist/entrypoints/storage.js';
import {
  compareValues,
  duckdb,
  duckdbBin,
  exactLong,
  localPath,
  positions,
  rowsById,
  sqlString,
  temporaryDirectory,
} from './engines.mjs';

const skip = !duckdbBin && 'Set ICEBERG_DUCKDB_BIN to a DuckDB CLI';

function scan(table) {
  return 'iceberg_scan(' + sqlString(localPath(table.metadataLocation)) + ')';
}

async function create(t, schema, options = {}) {
  const directory = await temporaryDirectory(t, 'iceberg-duckdb');
  return LocalTable.create(join(directory, 'table'), schema, {
    formatVersion: 2,
    ...options,
  });
}

const keyed = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'id', type: 'long', required: true },
    { id: 2, name: 'region', type: 'string', required: false },
  ],
};

describe('DuckDB reads tables written by iceberg-typescript', { skip }, () => {
  test('K1 primitive values survive a write and a DuckDB scan', async (t) => {
    const schema = {
      type: 'struct',
      'schema-id': 0,
      fields: [
        { id: 1, name: 'id', type: 'long', required: true },
        { id: 2, name: 'name', type: 'string', required: false },
        { id: 3, name: 'amount', type: 'decimal(12, 2)', required: true },
        { id: 4, name: 'score', type: 'double', required: true },
        { id: 5, name: 'day', type: 'date', required: true },
        { id: 6, name: 'at', type: 'timestamptz', required: true },
        { id: 7, name: 'flag', type: 'boolean', required: true },
        { id: 8, name: 'payload', type: 'binary', required: true },
      ],
    };
    const created = await create(t, schema);
    const table = await created.append([
      {
        id: exactLong,
        name: 'émoji 🚀',
        amount: '12345.67',
        score: 1.5,
        day: 19782,
        at: 1_709_164_800_123_456n,
        flag: true,
        payload: Uint8Array.of(0, 255),
      },
      {
        id: -1n,
        name: null,
        amount: '-0.01',
        score: -2.25,
        day: -1,
        at: -1n,
        flag: false,
        payload: Uint8Array.of(),
      },
    ]);
    const rows = await duckdb(
      'SELECT CAST(id AS VARCHAR) AS id, name, ' +
        'CAST(amount AS VARCHAR) AS amount, score, ' +
        'CAST("day" AS VARCHAR) AS "day", ' +
        'CAST(epoch_us("at") AS VARCHAR) AS "at", ' +
        'flag, hex(payload) AS payload FROM ' +
        scan(table),
    );
    rows.sort((left, right) =>
      compareValues(BigInt(left.id), BigInt(right.id)),
    );
    assert.deepEqual(rows, [
      {
        id: '-1',
        name: null,
        amount: '-0.01',
        score: -2.25,
        day: '1969-12-31',
        at: '-1',
        flag: false,
        payload: '',
      },
      {
        id: String(exactLong),
        name: 'émoji 🚀',
        amount: '12345.67',
        score: 1.5,
        day: '2024-02-29',
        at: '1709164800123456',
        flag: true,
        payload: '00FF',
      },
    ]);
  });

  test('K2 DuckDB applies v2 position deletes', async (t) => {
    const created = await create(t, keyed);
    const rows = Array.from({ length: 100 }, (_, index) => ({
      id: BigInt(index),
      region: index % 2 ? 'eu' : 'us',
    }));
    const table = await created.append(rows);
    const doomed = await positions(
      table.scan({
        columns: ['_file', '_pos'],
        where: { op: 'lt', column: 'id', value: 10n },
      }),
    );
    assert.equal(doomed.length, 10);
    const deleted = await table.deletePositions(doomed);
    const summary = deleted.metadata.snapshots.at(-1).summary;
    assert.equal(summary['added-position-deletes'], '10');
    assert.equal(await deleted.countRows(), 90n);
    assert.deepEqual(
      await duckdb(
        'SELECT CAST(count(*) AS VARCHAR) AS n, ' +
          'CAST(min(id) AS VARCHAR) AS low FROM ' +
          scan(deleted),
      ),
      [{ n: '90', low: '10' }],
    );
  });

  test('K3 each metadata version pins its own snapshot', async (t) => {
    const created = await create(t, keyed);
    const first = await created.append([
      { id: 1n, region: 'eu' },
      { id: 2n, region: 'eu' },
      { id: 3n, region: 'us' },
    ]);
    const second = await first.append([
      { id: 4n, region: 'us' },
      { id: 5n, region: 'ap' },
    ]);
    const count = 'SELECT CAST(count(*) AS VARCHAR) AS n FROM ';
    assert.deepEqual(await duckdb(count + scan(first)), [{ n: '3' }]);
    assert.deepEqual(await duckdb(count + scan(second)), [{ n: '5' }]);
  });

  test('K4 DuckDB resolves renamed columns and evolved partitions by field id', async (t) => {
    const created = await create(t, keyed);
    const seeded = await created.append([
      { id: 1n, region: 'eu' },
      { id: 2n, region: 'us' },
    ]);
    const renamed = await seeded.updateSchema((update) =>
      update.renameColumn('region', 'area'),
    );
    const partitioned = await renamed.updatePartitionSpec([
      { 'source-id': 2, name: 'area', transform: 'identity' },
    ]);
    const table = await partitioned.append([{ id: 3n, area: 'eu' }]);
    assert.deepEqual(
      (await rowsById(table.scan())).map(({ id, area }) => ({ id, area })),
      [
        { id: 1n, area: 'eu' },
        { id: 2n, area: 'us' },
        { id: 3n, area: 'eu' },
      ],
    );
    const rows = await duckdb(
      'SELECT CAST(id AS VARCHAR) AS id, area FROM ' + scan(table),
    );
    rows.sort((left, right) => compareValues(left.id, right.id));
    assert.deepEqual(rows, [
      { id: '1', area: 'eu' },
      { id: '2', area: 'us' },
      { id: '3', area: 'eu' },
    ]);
  });
});

describe('iceberg-typescript reads files written by DuckDB', { skip }, () => {
  test('K6 DuckDB and TypeScript apply both v2 delete types after evolution',
    async (t) => {
      const table = await create(t, keyed);
      const dir = await temporaryDirectory(t, 'iceberg-duckdb-v2-data');
      const path = sqlString(join(dir, 'original.parquet'));
      await duckdb('SELECT count(*) FROM ' + path, [
        `COPY (SELECT id::BIGINT AS id, region FROM (VALUES
          (1, 'old'), (2, 'position'), (3, 'keep')) AS rows(id, region))
          TO ${path} (FORMAT parquet, FIELD_IDS {id: 1, region: 2})`,
      ]);
      const original = await table.appendFiles([
        await describeDataFile(
          localFileIO, table.metadata, join(dir, 'original.parquet'),
        ),
      ]);
      const equal = await original.deleteEqual(['id'], [{ id: 1n }]);
      const partitioned = await equal.updatePartitionSpec([
        { 'source-id': 2, name: 'region', transform: 'identity' },
      ]);
      const evolved = await partitioned.append([
        { id: 1n, region: 'new' }, { id: 4n, region: 'keep' },
      ]);
      const targets = await positions(evolved.scan({
        columns: ['_file', '_pos'],
        where: { op: 'eq', column: 'id', value: 2n },
      }));
      assert.equal(targets.length, 1);
      const final = await evolved.deletePositions(targets);
      const rows = await rowsById(final.scan());
      assert.deepEqual(rows, [
        { id: 1n, region: 'new' }, { id: 3n, region: 'keep' },
        { id: 4n, region: 'keep' },
      ]);
      assert.deepEqual(await duckdb(
        'SELECT id::VARCHAR AS id, region FROM ' + scan(final) +
          ' ORDER BY CAST(id AS BIGINT)',
      ), rows.map(({ id, region }) => ({ id: String(id), region })));
    });

  test('K5 a zstd Parquet file with five row groups decodes exactly',
    async (t) => {
    const directory = await temporaryDirectory(t, 'iceberg-duckdb-parquet');
    const path = join(directory, 'duckdb.parquet');
    const rows = await duckdb('SELECT count(*) AS n FROM ' + sqlString(path), [
      'COPY (SELECT range AS id, ' +
        "'name-' || CAST(range AS VARCHAR) AS name, " +
        'CAST(range * 0.5 AS DOUBLE) AS half, ' +
        "DATE '2024-01-01' + CAST(range AS INTEGER) AS day, " +
        'CAST(range / 4 AS DECIMAL(12, 2)) AS amount FROM range(5000)) ' +
        'TO ' +
        sqlString(path) +
        ' (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 1000)',
    ]);
    assert.deepEqual(rows, [{ n: 5000 }]);
    const schema = {
      type: 'struct',
      'schema-id': 0,
      fields: [
        { id: 1, name: 'id', type: 'long', required: false },
        { id: 2, name: 'name', type: 'string', required: false },
        { id: 3, name: 'half', type: 'double', required: false },
        { id: 4, name: 'day', type: 'date', required: false },
        { id: 5, name: 'amount', type: 'decimal(12, 2)', required: false },
      ],
    };
    const nameMapping = schema.fields.map((field) => ({
      'field-id': field.id,
      names: [field.name],
    }));
    const decoded = await decodeParquet(await readFile(path), schema, {
      nameMapping,
    });
    assert.equal(decoded.length, 5000);
    assert.deepEqual(decoded[1], {
      id: 1n,
      name: 'name-1',
      half: 0.5,
      day: 19724,
      amount: '0.25',
    });
    assert.deepEqual(decoded[4999], {
      id: 4999n,
      name: 'name-4999',
      half: 2499.5,
      day: 19723 + 4999,
      amount: '1249.75',
    });
    assert.equal(
      decoded.reduce((sum, row) => sum + row.id, 0n),
      12_497_500n,
    );
  });
});
