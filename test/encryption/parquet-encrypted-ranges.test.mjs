import assert from 'node:assert/strict';
import { randomBytes } from 'node:crypto';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { IcebergTable } from '../../dist/index.js';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { localFileIO } from '../../dist/entrypoints/storage.js';
import { openRangeFile } from '../../dist/io/files/file-io.js';
import { openModularParquet } from '../../dist/parquet/encryption.js';
import {
  fixtureEncryption,
  fixtureMasterKeyId,
} from './encryption-fixture.mjs';

test(
  'projects encrypted nested Parquet fields with their original column ordinals',
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), 'iceberg-encrypted-projection-'));
    t.after(() => rm(root, { recursive: true, force: true }));
    const schema = {
      type: 'struct',
      'schema-id': 0,
      fields: [
        { id: 1, name: 'id', type: 'long', required: true },
        {
          id: 2,
          name: 'info',
          required: false,
          type: {
            type: 'struct',
            fields: [
              { id: 3, name: 'payload', type: 'binary', required: true },
              { id: 4, name: 'x.y', type: 'int', required: true },
              {
                id: 5,
                name: 'x',
                required: true,
                type: {
                  type: 'struct',
                  fields: [{ id: 6, name: 'y', type: 'int', required: true }],
                },
              },
            ],
          },
        },
      ],
    };
    let table = await LocalTable.create(root, schema, {
      formatVersion: 3,
      properties: { 'encryption.key-id': fixtureMasterKeyId },
    });
    const encryption = fixtureEncryption;
    table = await table.append(
      [
        { id: 1n, info: { payload: randomBytes(1024), 'x.y': 7, x: { y: 8 } } },
        { id: 2n, info: null },
      ],
      { encryption },
    );
    const projected = await Array.fromAsync(
      table.scan({ encryption, columns: [['info', 'x.y'], 'info.x.y'] }),
    );
    assert.deepEqual(projected, [
      { info: { 'x.y': 7, x: { y: 8 } } },
      { info: null },
    ]);
    const [{ file }] = await table.planFiles({ encryption });
    const range = await openRangeFile(localFileIO, file.path, file.fileSize);
    const { metadata } = await openModularParquet(
      range,
      file.keyMetadata,
      file.path,
    );
    const size = metadata.row_groups
      .flatMap((group) => group.columns)
      .filter((column) => column.meta_data.path_in_schema.at(-1) === 'payload')
      .reduce(
        (size, column) => size + column.meta_data.total_compressed_size,
        0n,
      );
    assert.ok(size > 1024n);
    assert.equal(file.columnSizes.get(3), size);
  },
);

test(
  'encrypted Parquet indexes seek projected pages and keep the column-index opt-out',
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), 'iceberg-encrypted-page-index-'));
    t.after(() => rm(root, { recursive: true, force: true }));
    const schema = {
      type: 'struct',
      'schema-id': 0,
      fields: [
        { id: 1, name: 'id', type: 'long', required: true },
        { id: 2, name: 'unused', type: 'binary', required: true },
        {
          id: 3,
          name: 'details',
          required: false,
          type: {
            type: 'struct',
            fields: [
              { id: 4, name: 'score.part', type: 'int', required: false },
            ],
          },
        },
        { id: 5, name: 'payload', type: 'binary', required: true },
        {
          id: 6,
          name: 'samples',
          required: true,
          type: {
            type: 'list',
            'element-id': 7,
            'element-required': true,
            element: 'int',
          },
        },
      ],
    };
    const encryption = fixtureEncryption;
    const rows = Array.from({ length: 256 }, (_, i) => ({
      id: BigInt(i),
      unused: Buffer.alloc(128, i),
      details: { 'score.part': i },
      payload: Buffer.alloc(4096, i),
      samples: i % 3 ? [i, i + 1] : [],
    }));
    for (const enabled of [true, false]) {
      let table = await LocalTable.create(join(root, String(enabled)), schema, {
        formatVersion: 3,
        properties: {
          'encryption.key-id': fixtureMasterKeyId,
          'write.parquet.page-size-bytes': '64',
          'write.parquet.compression-codec': 'uncompressed',
          'write.parquet.row-group-size-bytes': '4000000',
          'write.parquet.stats-enabled.column.payload': 'false',
          ...(!enabled && { 'write.parquet.page-index-enabled': 'false' }),
        },
      });
      table = await table.append(rows, { encryption });
      const [{ file }] = await table.planFiles({ encryption });
      const range = await openRangeFile(localFileIO, file.path, file.fileSize);
      const { metadata } = await openModularParquet(
        range,
        file.keyMetadata,
        file.path,
      );
      const [group] = metadata.row_groups;
      const [, , score, payload] = group.columns;
      assert.equal(Boolean(score.column_index_length), enabled);
      assert.ok(
        score.offset_index_length > 32 && payload.offset_index_length > 32,
      );
      assert.equal(payload.column_index_length, undefined);
      let requested = 0n;
      const io = {
        ...localFileIO,
        readRange(path, offset, size) {
          if (path === file.path) {
            requested += BigInt(size);
          }
          return localFileIO.readRange(path, offset, size);
        },
      };
      const opened = await IcebergTable.fromMetadata(
        table.metadataLocation,
        io,
      );
      const matches = await Array.fromAsync(
        opened.scan({
          encryption,
          columns: ['id', 'payload', 'samples'],
          lineage: true,
          where: { op: 'eq', column: ['details', 'score.part'], value: 146 },
        }),
      );
      assert.deepEqual(
        matches.map((row) => ({ ...row, payload: Buffer.from(row.payload) })),
        [
          {
            id: 146n,
            payload: rows[146].payload,
            samples: rows[146].samples,
            _row_id: 146n,
            _last_updated_sequence_number: 1n,
          },
        ],
      );
      assert.ok(
        enabled ? requested < 180_000n : requested > 1_000_000n,
        'read ' + requested,
      );
    }
  },
);

test(
  'combines encrypted Parquet ranges and authenticates the modules separately',
  async (t) => {
    const root = await mkdtemp(
      join(tmpdir(), 'iceberg-encrypted-parquet-ranges-'),
    );
    t.after(() => rm(root, { recursive: true, force: true }));
    const fields = [
      { id: 1, name: 'id', type: 'int', required: true },
      { id: 2, name: 'label', type: 'string', required: true },
      ...Array.from({ length: 8 }, (_, i) => ({
        id: i + 3,
        name: 'c' + i,
        type: 'int',
        required: true,
      })),
    ];
    const schema = { type: 'struct', 'schema-id': 0, fields };
    const rows = Array.from({ length: 128 }, (_, id) =>
      Object.fromEntries(
        fields.map(({ name }, i) => [
          name,
          name === 'label' ? 'label-' + (id % 3) : id + i,
        ]),
      ),
    );
    const encryption = fixtureEncryption;
    const table = await (
      await LocalTable.create(root, schema, {
        formatVersion: 3,
        properties: {
          'encryption.key-id': fixtureMasterKeyId,
          'write.parquet.page-row-limit': '8',
          'write.parquet.compression-codec': 'uncompressed',
          'parquet.enable.dictionary': 'false',
          'write.parquet.dict-encoding-enabled.column.label': 'true',
        },
      })
    ).append(rows, { encryption });
    const [{ file }] = await table.planFiles({ encryption });
    const range = await openRangeFile(localFileIO, file.path, file.fileSize);
    const { metadata } = await openModularParquet(
      range,
      file.keyMetadata,
      file.path,
    );
    const [{ columns }] = metadata.row_groups;
    const data = columns.map(({ meta_data: column }) => {
      const start = column.dictionary_page_offset ?? column.data_page_offset;
      return [start, start + column.total_compressed_size];
    });
    const indexes = columns.map((column) => [
      column.offset_index_offset,
      column.offset_index_offset + BigInt(column.offset_index_length),
    ]);
    const indexSize = ([start, end]) => end - start;
    for (const ranges of [data, indexes]) {
      for (let i = 1; i < ranges.length; i++) {
        assert.equal(ranges[i - 1][1], ranges[i][0]);
      }
    }
    assert.ok(
      columns[1].meta_data.dictionary_page_offset <
        columns[1].meta_data.data_page_offset,
    );
    const from = data[0][0];
    const to = data.at(-1)[1];
    const projectedIndexes = [indexes[1][0], indexes.at(-1)[1]];
    const swapped = indexes.findIndex(
      (value, i) =>
        i >= 2 &&
        indexes
          .slice(i + 1)
          .some((other) => indexSize(value) === indexSize(other)),
    );
    assert.ok(swapped >= 2);
    const partner = indexes.findIndex(
      (value, i) =>
        i > swapped && indexSize(value) === indexSize(indexes[swapped]),
    );
    assert.ok(partner > swapped);
    let readFailure = false;
    let swapIndexes = false;
    const requests = [];
    const opened = await IcebergTable.fromMetadata(table.metadataLocation, {
      ...localFileIO,
      async readRange(path, offset, length) {
        if (path !== file.path) {
          return localFileIO.readRange(path, offset, length);
        }
        const end = offset + BigInt(length);
        requests.push([offset, end]);
        if (readFailure && offset === from && end === to) {
          throw new Error('Combined range unavailable');
        }
        const bytes = await localFileIO.readRange(path, offset, length);
        if (
          !swapIndexes ||
          offset !== projectedIndexes[0] ||
          end !== projectedIndexes[1]
        ) {
          return bytes;
        }
        const [left, right] = [indexes[swapped], indexes[partner]].map(
          ([start, end]) => [Number(start - offset), Number(end - offset)],
        );
        const changed = Buffer.from(bytes);
        changed.set(bytes.subarray(...right), left[0]);
        changed.set(bytes.subarray(...left), right[0]);
        return changed;
      },
    });
    const readData = () =>
      requests.filter(([start, end]) => start >= from && end <= to);
    assert.deepEqual(await Array.fromAsync(opened.scan({ encryption })), rows);
    assert.deepEqual(readData(), [[from, to]]);
    requests.length = 0;
    readFailure = true;
    assert.deepEqual(await Array.fromAsync(opened.scan({ encryption })), rows);
    assert.deepEqual(readData(), [[from, to], ...data]);
    readFailure = false;
    requests.length = 0;
    assert.deepEqual(
      await Array.fromAsync(opened.scan({ encryption, columns: ['id', 'c0'] })),
      rows.map(({ id, c0 }) => ({ id, c0 })),
    );
    assert.deepEqual(readData(), [data[0], data[2]]);

    const options = { encryption, where: { op: 'eq', column: 'id', value: 1 } };
    requests.length = 0;
    assert.deepEqual(
      await Array.fromAsync(opened.scan(options)),
      rows.slice(1, 2),
    );
    assert.ok(
      requests.some(
        ([start, end]) =>
          start === projectedIndexes[0] && end === projectedIndexes[1],
      ),
    );
    assert.ok(
      readData().some(
        ([start, end]) =>
          start <= data[1][0] && end > columns[1].meta_data.data_page_offset,
      ),
    );
    const readWhole = ([from, to]) =>
      readData().some(([start, end]) => start <= from && end >= to);
    assert.ok(!readWhole(data[swapped]) && !readWhole(data[partner]));

    requests.length = 0;
    swapIndexes = true;
    assert.deepEqual(
      await Array.fromAsync(opened.scan(options)),
      rows.slice(1, 2),
    );
    assert.ok(readWhole(data[swapped]) && readWhole(data[partner]));
    assert.ok(!readWhole(data[0]));
  },
);
