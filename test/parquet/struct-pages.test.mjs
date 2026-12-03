import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import {
  parquetFixture,
  parquetMetadata,
  parquetV1Page,
} from './parquet-fixtures.mjs';
import {
  decodeParquet, decodeParquetFile, decodeParquetFileRows,
} from '../../dist/entrypoints/parquet.js';
import { IcebergTable } from '../../dist/index.js';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { localFileIO } from '../../dist/entrypoints/storage.js';
import { scanRangeOpeners } from '../../dist/io/files/file-io.js';
import { parquetNativeColumns } from '../../dist/metadata/name-mapping.js';

test(
  'checks optional struct definition levels across different leaf page boundaries',
  async () => {
    const leaves = ['left', 'right'].map((name, index) => ({
      id: 2 + index,
      name,
      type: 'int',
      required: true,
    }));
    const definition = {
      type: 'struct',
      'schema-id': 0,
      fields: [
        {
          id: 1,
          name: 'parent',
          type: { type: 'struct', fields: leaves },
          required: false,
        },
      ],
    };
    const length = 30;
    const present = (row) => row % 5 !== 0 && row % 7 !== 0;
    const file = (mismatchedRow) =>
      parquetFixture(
        [
          { field_3: 1, field_4: 'parent', field_5: 2, field_9: 1 },
          ...leaves.map(({ id, name }) => ({
            field_1: 1,
            field_3: 0,
            field_4: name,
            field_9: id,
          })),
        ],
        leaves.map(({ name }, column) => {
          const boundaries =
            column === 0 ? [0, 5, 24, length] : [0, 13, 28, length];
          const pages = boundaries.slice(1).map((end, page) => {
            const start = boundaries[page];
            const bitmap = Buffer.alloc(Math.ceil((end - start) / 8));
            const values = [];
            for (let row = start; row < end; row++) {
              if (present(row) === (column === 1 && row === mismatchedRow)) {
                continue;
              }
              bitmap[(row - start) >>> 3] |= 1 << ((row - start) & 7);
              values.push(column === 0 ? row : -row);
            }
            const payload = Buffer.alloc(5 + bitmap.length + 4 * values.length);
            payload.writeUInt32LE(1 + bitmap.length);
            payload[4] = bitmap.length * 2 + 1;
            bitmap.copy(payload, 5);
            for (const [index, value] of values.entries()) {
              payload.writeInt32LE(value, 5 + bitmap.length + 4 * index);
            }
            return parquetV1Page(payload, end - start);
          });
          return { path: ['parent', name], type: 1, pages };
        }),
        length,
      );
    const expected = Array.from({ length }, (_, row) => ({
      parent: present(row) ? { left: row, right: -row } : null,
    }));
    for (const options of [{}, { [parquetNativeColumns]: 'nested' }]) {
      assert.deepEqual(
        await decodeParquet(file(), definition, options),
        expected,
      );
      await assert.rejects(
        decodeParquet(file(23), definition, options),
        /Inconsistent Parquet struct definition levels/,
      );
      const readOptions = { ...options, limit: 11 };
      for (const readRows of [
        (range) => Array.fromAsync(
          decodeParquetFile(range, definition, readOptions),
        ),
        (range) => decodeParquetFileRows(range, definition, readOptions),
      ]) {
        const readPrefix = (bytes) => readRows({
          size: bytes.length,
          async read(start, count) {
            return bytes.subarray(start, start + count);
          },
        });
        assert.deepEqual(await readPrefix(file(23)), expected.slice(0, 11));
        await assert.rejects(
          readPrefix(file(7)), /Inconsistent Parquet struct definition levels/,
        );
      }
    }
  },
);

test(
  'preserves struct parent nulls and child nulls in projected Parquet batches',
  async (t) => {
    const dir = await mkdtemp(
      join(tmpdir(), 'iceberg-parquet-struct-columns-'),
    );
    t.after(() => rm(dir, { recursive: true, force: true }));
    const definition = {
      type: 'struct',
      'schema-id': 0,
      fields: [
        { id: 1, name: 'id', type: 'int', required: true },
        {
          id: 2,
          name: 'optional',
          required: false,
          type: {
            type: 'struct',
            fields: [
              { id: 3, name: 'first.score', type: 'int', required: true },
              { id: 4, name: 'label', type: 'string', required: true },
            ],
          },
        },
        {
          id: 5,
          name: 'required',
          required: true,
          type: {
            type: 'struct',
            fields: [{ id: 6, name: 'label', type: 'string', required: false }],
          },
        },
        {
          id: 7,
          name: 'mixed',
          required: false,
          type: {
            type: 'struct',
            fields: [{ id: 8, name: 'label', type: 'string', required: false }],
          },
        },
      ],
    };
    const empty = await LocalTable.create(dir, definition, {
      properties: { 'write.parquet.page-row-limit': '3' },
    });
    const rows = Array.from({ length: 24 }, (_, id) => ({
      id,
      optional:
        id % 2 === 0 ? null : { 'first.score': id, label: 'label-' + id },
      required: { label: id % 3 ? null : 'required-' + id },
      mixed: id % 3 ? { label: null } : null,
    }));
    const table = await empty.append(rows, { maxRowsPerFile: 8 });
    const fullRead = await IcebergTable.fromMetadata(table.metadataLocation, {
      read: localFileIO.read,
    });
    for (const reader of [table, fullRead]) {
      assert.deepEqual(
        await Array.fromAsync(
          reader.scan({ fileConcurrency: 2, rowGroupConcurrency: 2 }),
        ),
        rows,
      );
      const batches = await Array.fromAsync(
        reader.scanColumns({
          columns: [['optional', 'first.score'], 'required', 'mixed'],
          batchSize: 5,
          fileConcurrency: 2,
        }),
      );
      assert.deepEqual(
        batches.flatMap((batch) => batch.columns.optional),
        rows.map(
          (row) =>
            row.optional && { 'first.score': row.optional['first.score'] },
        ),
      );
      assert.deepEqual(
        batches.flatMap((batch) => batch.columns.required),
        rows.map((row) => row.required),
      );
      assert.deepEqual(
        batches.flatMap((batch) => batch.columns.mixed),
        rows.map((row) => row.mixed),
      );
    }
  },
);

test(
  'reuses flattened struct pages across handles beside mutable binary columns and reads evolved defaults',
  async (t) => {
    const directory = await mkdtemp(
      join(tmpdir(), 'iceberg-cached-struct-pages-'),
    );
    t.after(() => rm(directory, { recursive: true, force: true }));
    const detail = {
      id: 2,
      name: 'detail',
      required: false,
      type: {
        type: 'struct',
        fields: [
          { id: 3, name: 'score', type: 'int', required: true },
          { id: 4, name: 'label', type: 'string', required: true },
        ],
      },
    };
    const definition = {
      type: 'struct',
      'schema-id': 0,
      fields: [
        { id: 1, name: 'id', type: 'int', required: true },
        detail,
        { id: 5, name: 'payload', type: 'binary', required: true },
      ],
    };
    const created = await LocalTable.create(directory, definition, {
      formatVersion: 3,
      properties: {
        'write.parquet.compression-codec': 'uncompressed',
        'write.parquet.page-row-limit': '8',
        'write.parquet.row-group-size-bytes': '1000000',
        'parquet.enable.dictionary': 'false',
      },
    });
    const rows = Array.from({ length: 128 }, (_, id) => ({
      id,
      detail: id % 3 ? { score: id * 2, label: 'label-' + id } : null,
      payload: Uint8Array.from(Buffer.alloc(512, id)),
    }));
    const first = await created.append(rows);
    const table = await first.updateSchema({
      ...definition,
      fields: definition.fields.map((field) =>
        field === detail
          ? {
              ...detail,
              type: {
                ...detail.type,
                fields: [
                  ...detail.type.fields,
                  {
                    id: 6,
                    name: 'age',
                    type: 'int',
                    required: true,
                    'initial-default': 19,
                    'write-default': 19,
                  },
                ],
              },
            }
          : field,
      ),
    });
    const [{ file }] = await table.planFiles();
    const { row_groups: groups } = parquetMetadata(
      await localFileIO.read(file.path),
    );
    assert.equal(groups.length, 1);
    const reads = [];
    const open = scanRangeOpeners.get(localFileIO);
    scanRangeOpeners.set(localFileIO, async (...args) => {
      const range = await open(...args);
      return {
        ...range,
        read(offset, length, signal) {
          reads.push([BigInt(offset), BigInt(offset) + BigInt(length)]);
          return range.read(offset, length, signal);
        },
      };
    });
    t.after(() => scanRangeOpeners.set(localFileIO, open));
    const wasRead = ({ meta_data: column }) => {
      const start = column.dictionary_page_offset ?? column.data_page_offset;
      return reads.some(
        ([from, to]) =>
          from < start + column.total_compressed_size && to > start,
      );
    };
    const expected = rows.map(({ detail, ...row }) => ({
      ...row,
      detail: detail && { ...detail, age: 19 },
    }));
    const expectedDetails = expected.map((row) => row.detail);
    const scan = (handle) =>
      Array.fromAsync(
        handle.scanColumns({ batchSize: 7, rowGroupConcurrency: 2 }),
      );
    const columns = groups[0].columns;
    const payloadColumn = columns.find(
      (column) => column.meta_data.path_in_schema[0] === 'payload',
    );
    await scan(first);
    assert.ok(wasRead(payloadColumn));
    await scan(first);
    reads.length = 0;
    const admitted = await scan(table);
    assert.equal(
      columns.every((column) => !wasRead(column)),
      !process.versions.deno,
    );
    assert.deepEqual(
      admitted.flatMap((batch) => batch.columns.detail),
      expectedDetails,
    );
    admitted[0].columns.detail[1].score = -100;
    new Uint8Array(admitted[0].columns.payload[1].buffer).fill(255);
    reads.length = 0;

    assert.deepEqual(await Array.fromAsync(table.scan()), expected);
    assert.equal(
      columns.every((column) => !wasRead(column)),
      !process.versions.deno,
    );
  },
);
