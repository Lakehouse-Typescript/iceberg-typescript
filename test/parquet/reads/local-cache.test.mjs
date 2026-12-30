import { scanArrow } from 'iceberg-typescript/arrow';
import assert from 'node:assert/strict';
import {
  mkdtemp,
  rename,
  rm,
  writeFile,
} from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { parquetMetadata } from '../parquet-fixtures.mjs';
import { encodeParquet } from 'iceberg-typescript/parquet';
import { IcebergTable } from 'iceberg-typescript';
import { LocalTable } from 'iceberg-typescript/table';
import { localFileIO } from 'iceberg-typescript/storage';
import { scanRangeOpeners } from '../../../dist/io/files/file-io.js';
import {
  cachesLocalFiles,
  createTable,
  rows,
  schema,
} from '../range-failures-fixture.mjs';

test(
  'repeated local Parquet scans reuse primitive pages and detect a same-size file replacement',
  async (t) => {
    const { table, file } = await createTable(t);
    const openRange = scanRangeOpeners.get(localFileIO);
    let reads = 0;
    scanRangeOpeners.set(localFileIO, async (...args) => {
      const range = await openRange(...args);
      return {
        ...range,
        read(...rangeArgs) {
          reads++;
          return range.read(...rangeArgs);
        },
      };
    });
    t.after(() => scanRangeOpeners.set(localFileIO, openRange));

    const scan = (column = 'score') =>
      Array.fromAsync(table.scanColumns({ columns: [column], batchSize: 16 }));
    const scores = rows.map((row) => row.score);
    assert.deepEqual(
      (await scan()).flatMap((batch) => batch.columns.score),
      scores,
    );
    assert.ok(reads > 0);
    assert.deepEqual(
      (await scan()).flatMap((batch) => batch.columns.score),
      scores,
    );
    reads = 0;
    const cached = await scan();
    assert.equal(reads === 0, cachesLocalFiles);
    cached[0].columns.score[0] = -999;
    assert.deepEqual(
      (await scan()).flatMap((batch) => batch.columns.score),
      scores,
    );
    assert.equal(reads === 0, cachesLocalFiles);
    await assert.rejects(table.scanColumns({
      columns: ['score'],
      readLimits: { parquetPageValues: 1 },
    }).next(), {
      icebergCode: 'DATA_SIZE_LIMIT',
    });
    reads = 0;
    assert.deepEqual(
      (await scan('id')).flatMap((batch) => batch.columns.id),
      rows.map((row) => row.id),
    );
    assert.ok(reads > 0);

    const original = Buffer.from(await localFileIO.read(file.path));
    const corrupted = Buffer.from(original);
    corrupted.write('BAD!');
    const replacement = new URL(`${file.path}.replacement`);
    await writeFile(replacement, corrupted);
    await rename(replacement, new URL(file.path));
    await assert.rejects(scan(), /Invalid Parquet file header/);
    await writeFile(replacement, original);
    await rename(replacement, new URL(file.path));
    assert.deepEqual(
      (await scan()).flatMap((batch) => batch.columns.score),
      scores,
    );
  },
);

test(
  'reads a cold portable Parquet file once for Arrow projection and lineage',
  { skip: !cachesLocalFiles },
  async (t) => {
    const { table, file } = await createTable(t);
    const open = scanRangeOpeners.get(localFileIO);
    const reads = [];
    scanRangeOpeners.set(localFileIO, async (path, ...args) => {
      const range = await open(path, ...args);
      return {
        ...range,
        read(offset, length, signal) {
          if (path === file.path) {
            reads.push([offset, length]);
          }
          return range.read(offset, length, signal);
        },
      };
    });
    t.after(() => scanRangeOpeners.set(localFileIO, open));
    const batches = await Array.fromAsync(scanArrow(table, {
      columns: ['tail', '_row_id', 'score', '_last_updated_sequence_number'],
      batchSize: 17,
    }));
    assert.deepEqual(reads, [[0, Number(file.fileSize)]]);
    const column = (name) => batches.flatMap(
      (batch) => Array.from(batch.getChild(name)),
    );
    assert.deepEqual(column('score'), rows.map(({ score }) => score));
    assert.deepEqual(column('tail'), rows.map(({ tail }) => tail));
    assert.deepEqual(
      column('_row_id'),
      rows.map((_, index) => file.firstRowId + BigInt(index)),
    );
    assert.deepEqual(
      column('_last_updated_sequence_number'), rows.map(() => 1n),
    );
  },
);

test(
  'rechecks an integer dictionary after a same-size Parquet replacement',
  async (t) => {
    const directory = await mkdtemp(
      join(tmpdir(), 'iceberg-parquet-dictionary-cache-'),
    );
    t.after(() => rm(directory, { recursive: true, force: true }));
    const definition = {
      ...schema,
      fields: [schema.fields[0], schema.fields[2], schema.fields[1]],
    };
    const properties = {
      'write.parquet.compression-codec': 'uncompressed',
      'write.parquet.encoding.column.padding': 'plain',
    };
    const data = (middle) =>
      Array.from({ length: 192 }, (_, id) => ({
        id: BigInt(id),
        score: [0, middle, 4][id % 3],
        padding: id.toString().padStart(3, '0') + '!'.repeat(75),
      }));
    const table = await (
      await LocalTable.create(directory, definition, { properties })
    ).append(data(2));
    const [{ file }] = await table.planFiles();
    const original = await localFileIO.read(file.path);
    const score = parquetMetadata(original).row_groups[0].columns[1].meta_data;
    assert.ok(
      score.encoding_stats.some((stat) => stat.encoding === 'RLE_DICTIONARY'),
    );
    const offset = Number(score.dictionary_page_offset);
    assert.ok(offset > 0 && offset < original.length - 4096);
    const openRange = scanRangeOpeners.get(localFileIO);
    let dictionaryReads = 0;
    scanRangeOpeners.set(localFileIO, async (...args) => {
      const range = await openRange(...args);
      return {
        ...range,
        read(start, ...rest) {
          if (start === offset) {
            dictionaryReads++;
          }
          return range.read(start, ...rest);
        },
      };
    });
    t.after(() => scanRangeOpeners.set(localFileIO, openRange));
    const scan = () =>
      Array.fromAsync(
        table.scan({
          columns: ['id'],
          where: { op: 'eq', column: 'score', value: 1 },
        }),
      );
    assert.deepEqual(await scan(), []);
    assert.equal(dictionaryReads, 1);
    assert.deepEqual(await scan(), []);
    assert.equal(dictionaryReads, cachesLocalFiles ? 1 : 2);
    const replacement = new URL(`${file.path}.replacement`);
    const bytes = encodeParquet(definition, data(1), properties);
    assert.equal(bytes.length, original.length);
    await writeFile(replacement, bytes);
    await rename(replacement, new URL(file.path));
    assert.deepEqual(
      await scan(),
      data(1)
        .filter((row) => row.score === 1)
        .map((row) => ({ id: row.id })),
    );
  },
);

test(
  'reuses local Parquet binary pages without sharing cached bytes with the caller',
  async (t) => {
    const directory = await mkdtemp(
      join(tmpdir(), 'iceberg-parquet-binary-cache-'),
    );
    t.after(() => rm(directory, { recursive: true, force: true }));
    const definition = {
      ...schema,
      fields: [
        { ...schema.fields[0], type: 'int' },
        { id: 2, name: 'payload', type: 'binary', required: false },
      ],
    };
    const input = Array.from({ length: 80 }, (_, id) => ({
      id,
      payload:
        id % 11 === 0 ? null : new Uint8Array(id % 7 === 0 ? 0 : 512).fill(id),
    }));
    const encode = (rows) =>
      encodeParquet(definition, rows, {
        'write.parquet.compression-codec': 'uncompressed',
        'write.parquet.page-row-limit': '8',
        'parquet.enable.dictionary': 'false',
      });
    const data = encode(input);
    const path = join(directory, 'input.parquet');
    await writeFile(path, data);
    const initial = await LocalTable.create(
      join(directory, 'table'),
      definition,
    );
    const table = await initial.appendFiles([
      await initial.describeDataFile(path),
    ]);
    const reopened = await IcebergTable.fromMetadata(table.metadataLocation);

    const openRange = scanRangeOpeners.get(localFileIO);
    let reads = 0;
    scanRangeOpeners.set(localFileIO, async (path, ...args) => {
      const range = await openRange(path, ...args);
      if (!path.endsWith('/input.parquet')) {
        return range;
      }
      return {
        ...range,
        read(...rangeArgs) {
          reads++;
          return range.read(...rangeArgs);
        },
      };
    });
    t.after(() => scanRangeOpeners.set(localFileIO, openRange));

    assert.deepEqual(await Array.fromAsync(table.scan()), input);
    assert.ok(reads > 0);
    const second = await Array.fromAsync(reopened.scan());
    assert.deepEqual(second, input);
    new Uint8Array(second[1].payload.buffer).fill(255);

    reads = 0;
    const columns = await Array.fromAsync(table.scanColumns());
    assert.deepEqual(
      columns.flatMap((batch) => batch.columns.id),
      input.map((row) => row.id),
    );
    assert.deepEqual(
      columns.flatMap((batch) => batch.columns.payload),
      input.map((row) => row.payload),
    );
    assert.equal(reads === 0, cachesLocalFiles);
    new Uint8Array(columns[0].columns.payload[1].buffer).fill(254);
    const batches = await Array.fromAsync(
      reopened.scanRowBatches({ batchSize: 9 }),
    );
    assert.deepEqual(batches.flat(), input);
    assert.equal(reads === 0, cachesLocalFiles);

    const selection = {
      where: {
        op: 'and',
        predicates: [
          { op: 'gte', column: 'id', value: 12 },
          { op: 'lt', column: 'id', value: 18 },
        ],
      },
    };
    const selected = input.slice(12, 18);
    for (let scan = 0; scan < 3; scan++) {
      const result = await Array.fromAsync(reopened.scan(selection));
      assert.deepEqual(result, selected);
      new Uint8Array(result[0].payload.buffer).fill(253);
    }

    const changed = input.map((row) =>
      row.id === 13 ? { ...row, payload: row.payload.with(0, 42) } : row,
    );
    const replacement = encode(changed);
    assert.equal(replacement.length, data.length);
    await writeFile(path + '.replacement', replacement);
    await rename(path + '.replacement', path);
    reads = 0;
    assert.deepEqual(await Array.fromAsync(reopened.scan()), changed);
    assert.ok(reads > 0);
  },
);
