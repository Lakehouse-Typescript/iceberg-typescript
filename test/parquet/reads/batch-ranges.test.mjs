import { traceFileRanges } from '../../runtime/test-files.mjs';
import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { parquetMetadata, readOffsetIndex } from '../parquet-fixtures.mjs';
import { IcebergTable, stringifyIcebergJson } from '../../../dist/index.js';
import { LocalTable } from '../../../dist/entrypoints/table.js';
import { localFileIO } from '../../../dist/entrypoints/storage.js';
import { scanRangeOpeners } from '../../../dist/io/files/file-io.js';
import {
  flatParquetColumnDecoder,
} from '../../../dist/parquet/read/pages/index.js';

const schema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'row.id', type: 'long', required: true },
    {
      id: 2,
      name: 'record',
      required: false,
      type: {
        type: 'struct',
        fields: [
          { id: 3, name: 'blob', type: 'binary', required: true },
          { id: 4, name: 'score', type: 'int', required: true },
          { id: 5, name: 'filter', type: 'int', required: true },
          { id: 6, name: 'key', type: 'int', required: true },
        ],
      },
    },
  ],
};

test(
  'orders overlapping Parquet row requests and closes the reader on return or error',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-parquet-row-iterator-'));
    t.after(() => rm(dir, { recursive: true, force: true }));
    const definition = {
      type: 'struct',
      'schema-id': 0,
      fields: [{ id: 1, name: 'id', type: 'int', required: false }],
    };
    const table = await (
      await LocalTable.create(dir, definition)
    ).append([{ id: 0 }, { id: 1 }, { id: null }, { id: 3 }]);
    const io = { ...localFileIO };
    const open = scanRangeOpeners.get(localFileIO);
    let opened = 0,
      closed = 0;
    scanRangeOpeners.set(io, async (...args) => {
      const range = await open(...args);
      opened++;
      return {
        ...range,
        async close() {
          await range.close();
          closed++;
        },
      };
    });
    const reopened = await IcebergTable.fromMetadata(
      table.metadataLocation,
      io,
    );
    const scan = reopened.scan();
    assert.notEqual(scan[Symbol.asyncIterator](), scan);
    const pending = [
      scan.next(),
      scan.next(),
      scan.return(Promise.resolve('closed')),
      scan.next(),
    ];
    assert.deepEqual(await Promise.all(pending), [
      { value: { id: 0 }, done: false },
      { value: { id: 1 }, done: false },
      { value: 'closed', done: true },
      { value: undefined, done: true },
    ]);
    assert.equal(opened, 1);
    assert.equal(closed, 1);

    const interrupted = reopened.scan();
    assert.deepEqual((await interrupted.next()).value, { id: 0 });
    const stop = new Error('interrupted');
    await assert.rejects(interrupted.throw(stop), (error) => error === stop);
    assert.equal((await interrupted.next()).done, true);
    assert.equal(closed, 2);

    const invalid = structuredClone(table.metadata);
    invalid.schemas[0].fields[0].required = true;
    const readInvalid = IcebergTable.fromMetadataJson(
      stringifyIcebergJson(invalid),
      table.metadataLocation,
      io,
    ).scan();
    assert.deepEqual((await readInvalid.next()).value, { id: 0 });
    assert.deepEqual((await readInvalid.next()).value, { id: 1 });
    await assert.rejects(readInvalid.next(), /Missing required field id/);
    assert.equal((await readInvalid.next()).done, true);
    assert.equal(opened, 3);
    assert.equal(closed, 3);
  },
);

test(
  'keeps delete positions aligned in batched Parquet scans across skipped pages',
  async (t) => {
    const root = await mkdtemp(
      join(tmpdir(), 'iceberg-batched-parquet-deletes-'),
    );
    t.after(() => rm(root, { recursive: true, force: true }));
    const definition = {
      type: 'struct',
      'schema-id': 0,
      fields: [
        { id: 1, name: 'id', type: 'int', required: true },
        { id: 2, name: 'key', type: 'int', required: true },
        { id: 3, name: 'label', type: 'string', required: true },
      ],
    };
    const input = Array.from({ length: 9000 }, (_, id) => ({
      id,
      key: id % 13,
      label: 'row-' + id,
    }));
    const positions = new Set([0, 4095, 4096, 8192, 8999]);
    const bounds = [
      [4000, 4120],
      [8100, 8300],
    ];
    const where = {
      op: 'or',
      predicates: bounds.map(([start, end]) => ({
        op: 'and',
        predicates: [
          { op: 'gte', column: 'id', value: start },
          { op: 'lt', column: 'id', value: end },
        ],
      })),
    };
    for (const formatVersion of [2, 3]) {
      let table = await LocalTable.create(
        join(root, String(formatVersion)),
        definition,
        {
          formatVersion,
          properties: { 'write.parquet.page-row-limit': '256' },
        },
      );
      table = await table.append(input);
      const [{ file }] = await table.planFiles();
      table = await table.deletePositions(
        [...positions].map((position) => ({
          path: file.path,
          position: BigInt(position),
        })),
      );
      table = await table.deleteEqual(['key'], [{ key: 3 }]);
      const visible = input.filter(
        ({ id, key }) => !positions.has(id) && key !== 3,
      );
      assert.deepEqual(
        await Array.fromAsync(table.scan({ columns: ['id'] })),
        visible.map(({ id }) => ({ id })),
      );

      const bytes = await localFileIO.read(file.path);
      const label = parquetMetadata(bytes).row_groups[0].columns.find(
        (chunk) => chunk.meta_data.path_in_schema[0] === 'label',
      );
      const view = new DataView(
        bytes.buffer,
        bytes.byteOffset + Number(label.offset_index_offset),
        label.offset_index_length,
      );
      const [firstPage] = readOffsetIndex({ view, offset: 0 }).page_locations;
      const reads = [];
      const ranged = await IcebergTable.fromMetadata(table.metadataLocation, {
        ...localFileIO,
        readRange(path, offset, length, ...args) {
          if (path === file.path) {
            reads.push([offset, offset + BigInt(length)]);
          }
          return localFileIO.readRange(path, offset, length, ...args);
        },
      });
      assert.deepEqual(
        await Array.fromAsync(ranged.scan({ columns: ['label'], where })),
        visible
          .filter(({ id }) =>
            bounds.some(([start, end]) => id >= start && id < end),
          )
          .map(({ label }) => ({ label })),
      );
      const firstPageEnd =
        firstPage.offset + BigInt(firstPage.compressed_page_size);
      assert.ok(
        reads.length > 0 &&
          reads.every(
            ([start, end]) => end <= firstPage.offset || start >= firstPageEnd,
          ),
      );
    }
  },
);

for (const formatVersion of [1, 2, 3]) {
  test(
    'v' +
      `${formatVersion}` +
      ' Parquet range reads skip omitted struct columns and keep ' +
      'filter and delete fields',
    async (t) => {
      const dir = await mkdtemp(join(tmpdir(), 'iceberg-parquet-projection-'));
      t.after(() => rm(dir, { recursive: true, force: true }));
      let table = await LocalTable.create(dir, schema, {
        formatVersion,
        properties: {
          'write.parquet.compression-codec': 'uncompressed',
          'write.parquet.row-group-size-bytes': '52000',
          'parquet.enable.dictionary': 'false',
        },
      });
      table = await table.append(
        Array.from({ length: 100 }, (_, index) => ({
          'row.id': BigInt(index),
          record:
            index === 20
              ? null
              : {
                  blob: Buffer.alloc(4096, index),
                  score: index * 3,
                  filter: [42, 47, 56].includes(index) ? 7 : 0,
                  key: index,
                },
        })),
      );
      const [{ file }] = await table.planFiles();
      if (formatVersion > 1) {
        table = await table.deleteEqual(
          [['record', 'key']],
          [{ record: { key: 47 } }],
        );
      }

      const reads = [];
      const opened = await IcebergTable.fromMetadata(
        table.metadataLocation, traceFileRanges(localFileIO, file.path, reads),
      );
      const footer = parquetMetadata(await localFileIO.read(file.path));
      const group = footer.row_groups.find(
        ({ columns }) =>
          columns[0].meta_data.statistics.min_value <= 42n &&
          columns[0].meta_data.statistics.max_value >= 42n,
      );
      const chunk = (name) =>
        group.columns.find(
          ({ meta_data: columnMetadata }) =>
            columnMetadata.path_in_schema.at(-1) === name,
        ).meta_data;
      const range = (column) => {
        const start = column.dictionary_page_offset ?? column.data_page_offset;
        return [start, start + column.total_compressed_size];
      };
      const wasRead = (column) => {
        const [start, end] = range(column);
        return reads.some(([from, to]) => from <= start && to >= end);
      };
      const blob = chunk('blob');
      assert.ok(blob.total_compressed_size > 8192n);
      const where = { op: 'eq', column: ['record', 'filter'], value: 7 };
      const columns = ['row.id', ['record', 'score']];
      const ids = formatVersion > 1 ? [42, 56] : [42, 47, 56];
      assert.deepEqual(
        await Array.fromAsync(
          opened.scan({ where, columns, lineage: formatVersion === 3 }),
        ),
        ids.map((id) => ({
          'row.id': BigInt(id),
          record: { score: id * 3 },
          ...(formatVersion === 3 && {
            _row_id: BigInt(id),
            _last_updated_sequence_number: 1n,
          }),
        })),
      );
      assert.ok(wasRead(chunk('score')));
      assert.ok(wasRead(chunk('filter')));
      if (formatVersion > 1) {
        assert.ok(wasRead(chunk('key')));
      }
      const [start, end] = range(blob);
      assert.ok(reads.every(([from, to]) => from >= end || to <= start));

      assert.deepEqual(
        await Array.fromAsync(
          opened.scan({
            where: { op: 'eq', column: 'row.id', value: 20n },
            columns,
          }),
        ),
        [{ 'row.id': 20n, record: null }],
      );

      reads.length = 0;
      const [row] = await Array.fromAsync(
        opened.scan({ where: { op: 'eq', column: 'row.id', value: 42n } }),
      );
      assert.equal(row['row.id'], 42n);
      assert.deepEqual(Buffer.from(row.record.blob), Buffer.alloc(4096, 42));
      assert.ok(wasRead(blob));
    },
  );
}

test(
  'copies numeric Parquet pages across batches and position deletes without changing values',
  async (t) => {
    const dir = await mkdtemp(
      join(tmpdir(), 'iceberg-parquet-numeric-batches-'),
    );
    t.after(() => rm(dir, { recursive: true, force: true }));
    const definition = {
      type: 'struct',
      'schema-id': 0,
      fields: [
        { id: 1, name: 'id', type: 'long', required: true },
        { id: 2, name: 'amount', type: 'int', required: true },
        { id: 3, name: 'reading', type: 'float', required: true },
        { id: 4, name: 'distance', type: 'double', required: true },
        { id: 5, name: 'day', type: 'date', required: false },
        { id: 6, name: 'extra', type: 'int', required: false },
      ],
    };
    const edge = [-0, 0, NaN, Infinity, -Infinity, 0.2, -51.125];
    const input = Array.from({ length: 73 }, (_, index) => ({
      id: 9_007_199_254_740_993n + BigInt(index),
      amount: index % 2 ? -2_147_483_648 + index : 2_147_483_647 - index,
      reading: Math.fround(edge[index % edge.length]),
      distance: edge[(index + 2) % edge.length],
      day: index > 17 && index < 29 ? null : index - 30,
      extra: index % 7 ? index * 13 : null,
    }));
    const skipped = new Set([0, 4, 5, 8, 10, 17, 68, 72]);
    async function scanBatches(table) {
      const batches = await Array.fromAsync(
        table.scanColumns({
          batchSize: 7,
          fileConcurrency: 2,
          rowGroupConcurrency: 2,
        }),
      );
      return batches.flatMap(({ rowCount, columns }) =>
        Array.from({ length: rowCount }, (_, index) =>
          Object.fromEntries(
            Object.entries(columns).map(([name, values]) => [
              name,
              values[index],
            ]),
          ),
        ),
      );
    }
    for (const pageVersion of ['v1', 'v2']) {
      let table = await LocalTable.create(join(dir, pageVersion), definition, {
        formatVersion: 3,
        properties: {
          'write.parquet.page-version': pageVersion,
          'write.parquet.page-row-limit': '5',
          'write.parquet.row-group-size-bytes': '400',
          'parquet.enable.dictionary': 'false',
        },
      });
      table = await table.append(input);
      const [{ file }] = await table.planFiles();
      const bytes = await localFileIO.read(file.path);
      const metadata = parquetMetadata(bytes);
      assert.ok(metadata.row_groups.length > 1);
      const dayElement = metadata.schema.find(
        (element) => element.name === 'day',
      );
      assert.ok(
        metadata.row_groups.some((group) => {
          const day = group.columns.find(
            (chunk) => chunk.meta_data.path_in_schema[0] === 'day',
          ).meta_data;
          const start = Number(day.data_page_offset);
          const buffer = Uint8Array.from(
            bytes.subarray(start, start + Number(day.total_compressed_size)),
          ).buffer;
          return flatParquetColumnDecoder(day, dayElement, {})(
            buffer,
            start,
            0,
            Number(group.num_rows),
          ).some(
            (page) =>
              page.columnData instanceof Int32Array &&
              page.columnData.length > 0,
          );
        }),
        'an optional date page with all values present decodes to an ' +
          'integer array',
      );
      for (let pass = 0; pass < 3; pass++) {
        assert.deepEqual(await scanBatches(table), input);
      }

      table = await table.deletePositions(
        [...skipped].map((position) => ({
          path: file.path,
          position: BigInt(position),
        })),
      );
      assert.deepEqual(
        await scanBatches(table),
        input.filter((_, index) => !skipped.has(index)),
      );
      table = await table.updateSchema({
        ...definition,
        fields: definition.fields.map((field) => {
          if (field.name === 'amount') {
            return { ...field, type: 'long' };
          }
          if (field.name === 'reading') {
            return { ...field, type: 'double' };
          }
          return field;
        }),
      });
      assert.deepEqual(
        await scanBatches(table),
        input
          .filter((_, index) => !skipped.has(index))
          .map((row) => ({ ...row, amount: BigInt(row.amount) })),
      );
    }
  },
);

test(
  'row batches validate sizes and return arrays independent of the scan cursor',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-row-batches-'));
    t.after(() => rm(dir, { recursive: true, force: true }));
    const definition = {
      type: 'struct',
      'schema-id': 0,
      fields: [{ id: 1, name: 'id', type: 'int', required: true }],
    };
    const initial = await LocalTable.create(dir, definition);
    assert.deepEqual(await Array.fromAsync(initial.scanRowBatches()), []);
    const rows = Array.from({ length: 7 }, (_, id) => ({ id }));
    const table = await initial.append(rows, { maxRowsPerFile: 2 });
    const expected = await Array.fromAsync(table.scan());
    const batches = await Array.fromAsync(
      table.scanRowBatches({ batchSize: 3, fileConcurrency: 2 }),
    );
    assert.deepEqual(
      batches.map((batch) => batch.length),
      [3, 3, 1],
    );
    assert.deepEqual(batches.flat(), expected);
    const scan = table.scanRowBatches({ batchSize: 3 });
    (await scan.next()).value.splice(0);
    assert.deepEqual((await scan.next()).value, expected.slice(3, 6));
    await scan.return();
    await assert.rejects(
      table.scanRowBatches({ batchSize: 0 }).next(),
      /batchSize must be a positive array length/,
    );
    assert.deepEqual(
      await Array.fromAsync(table.scanRowBatches({ limit: 0 })),
      [],
    );
  },
);
