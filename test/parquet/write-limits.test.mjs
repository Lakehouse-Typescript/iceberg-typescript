import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  decodeParquet,
  encodeParquet,
} from '../../dist/entrypoints/parquet.js';
import { readCompactStruct } from '../../dist/parquet/thrift.js';
import { ParquetBatchEncoder } from '../../dist/parquet/write/index.js';
import { parquetMetadata, readOffsetIndex } from './parquet-fixtures.mjs';

const label = { id: 1, name: 'label', type: 'string', required: true };
const items = {
  id: 1, name: 'items', required: false,
  type: {
    type: 'list', 'element-id': 2, element: 'int', 'element-required': false,
  },
};
const schema = (field) => ({
  type: 'struct', 'schema-id': 0, fields: [field],
});
const decoded = 'write.parquet.max-decoded-page-bytes';
const values = 'write.parquet.max-page-values';
const plain = { 'write.parquet.compression-codec': 'uncompressed' };

function pages(bytes) {
  const [column] = parquetMetadata(bytes).row_groups[0].columns;
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  const { page_locations: locations } = readOffsetIndex({
    view, offset: Number(column.offset_index_offset),
  });
  return locations.map(({
    offset,
    first_row_index: firstRowIndex,
    compressed_page_size: compressedPageSize,
  }) => {
    const reader = { view, offset: Number(offset) };
    const header = readCompactStruct(reader);
    assert.equal(reader.offset - Number(offset) + header.field_3,
      compressedPageSize);
    return { row: firstRowIndex, header };
  });
}

for (const [version, type] of [['v1', 0], ['v2', 3]]) {
  test(`Parquet ${version} splits actual UTF-8 page bytes at row boundaries`,
    async () => {
      const definition = schema(label);
      const rows = ['雪abc', '光def', '花ghi'].map((value) => ({ label: value }));
      const bytes = encodeParquet(definition, rows, {
        ...plain,
        [decoded]: '20',
        'write.parquet.page-version': version,
      });
      const written = pages(bytes);
      assert.deepEqual(written.map(({ row }) => row), [0n, 1n]);
      assert.deepEqual(written.map(({ header }) => header.field_2), [10, 20]);
      assert.ok(written.every(({ header }) => header.field_1 === type));
      assert.deepEqual(await decodeParquet(bytes, definition, {
        readLimits: { parquetDecodedPageBytes: 20 },
      }), rows);
    });

  test(`Parquet ${version} preserves nested rows under the page value limit`,
    async () => {
      const definition = schema(items);
      const rows = [[1, null, 2], null, [3, 4], [], [5, 6, 7, 8]].map(
        (list) => ({ items: list }),
      );
      const properties = {
        ...plain, [values]: '4', 'write.parquet.page-version': version,
      };
      const bytes = encodeParquet(definition, rows, properties);
      const written = pages(bytes);
      const counts = written.map(({ header }) =>
        (header.field_5 ?? header.field_8).field_1,
      );
      assert.ok(written.length > 1);
      assert.ok(counts.every((count) => count <= 4));
      assert.ok(counts.includes(4));
      assert.equal(counts.reduce((sum, count) => sum + count, 0), 11);
      assert.deepEqual(await decodeParquet(bytes, definition, {
        readLimits: { parquetPageValues: 4 },
      }), rows);
      assert.throws(
        () => encodeParquet(
          definition, [{ items: [1, 2, 3, 4, 5] }], properties,
        ),
        { icebergCode: 'DATA_SIZE_LIMIT', message: /value count.*5, limit 4/ },
      );
    });
}

test('Parquet writes packed required integers with defaults and rejects missing rows', async () => {
  const definition = {
    type: 'struct', 'schema-id': 0,
    fields: [
      { id: 1, name: 'id', type: 'int', required: true },
      {
        id: 2, name: 'metric', type: 'int',
        required: true, 'write-default': -12,
      },
    ],
  };
  const rows = Array.from({ length: 512 }, (_, i) => ({
    id: i === 0 ? -2147483648 : i,
    ...(i % 3 ? { metric: i * 10 } : {}),
  }));
  const expected = rows.map(({ id, metric = -12 }) => ({ id, metric }));
  for (const version of ['v1', 'v2']) {
    const properties = {
      ...plain,
      'write.parquet.page-version': version,
      'write.parquet.page-row-limit': '139',
      'write.parquet.encoding.column.id': 'plain',
    };
    assert.deepEqual(
      await decodeParquet(
        encodeParquet(definition, rows, properties), definition,
      ),
      expected,
    );
    const sparse = rows.slice();
    delete sparse[311];
    assert.throws(() => encodeParquet(definition, sparse, properties), {
      icebergCode: 'INVALID_ARGUMENT',
    });
  }
});

test('Parquet falls back to direct encoding at dictionary limits', async () => {
  const definition = schema(label);
  const rows = Array.from({ length: 100 }, (_, index) => ({
    label: index % 2 ? 'abcdefgh1234' : 'ijklmnop5678',
  }));
  for (const [properties, dictionary] of [
    [{ [decoded]: '32', [values]: '2' }, true],
    [{ [decoded]: '31', [values]: '2' }, false],
    [{ [decoded]: '32', [values]: '1' }, false],
  ]) {
    const bytes = encodeParquet(definition, rows, { ...plain, ...properties });
    const [column] = parquetMetadata(bytes).row_groups[0].columns;
    assert.equal(
      column.meta_data.dictionary_page_offset !== undefined, dictionary,
    );
    assert.deepEqual(await decodeParquet(bytes, definition, {
      readLimits: {
        parquetDecodedPageBytes: Number(properties[decoded]),
        parquetPageValues: Number(properties[values]),
      },
    }), rows);
  }
  assert.throws(
    () => encodeParquet(definition, rows, { ...plain, [decoded]: '15' }),
    { icebergCode: 'DATA_SIZE_LIMIT', message: /decoded bytes.*16, limit 15/ },
  );
});

test('Parquet delete writers honor their own page limits', () => {
  const definition = schema(label);
  const rows = [{ label: 'abcdefgh1234' }];
  const properties = {
    ...plain,
    [decoded]: '15',
    'write.delete.parquet.max-decoded-page-bytes': '16',
  };
  assert.doesNotThrow(() => encodeParquet(definition, rows, properties, true));
  assert.throws(() => encodeParquet(definition, rows, properties), {
    icebergCode: 'DATA_SIZE_LIMIT',
  });
  properties[decoded] = '2147483648';
  assert.throws(() => encodeParquet(definition, rows, properties), {
    icebergCode: 'INVALID_ARGUMENT',
  });
});

test('a rejected Parquet page leaves the writer ready to retry', async () => {
  const definition = {
    ...schema(label),
    fields: [
      { id: 2, name: 'id', type: 'int', required: true },
      label,
    ],
  };
  const writer = new ParquetBatchEncoder(definition, {
    ...plain, [decoded]: '12',
  });
  const first = { id: 1, label: '雪abc' };
  const last = { id: 3, label: '光def' };
  const before = writer.append([first]);
  assert.throws(
    () => writer.append([{ id: 2, label: 'oversized value' }]),
    { icebergCode: 'DATA_SIZE_LIMIT' },
  );
  const after = writer.append([last]);
  const bytes = Buffer.concat([
    before.bytes, after.bytes, writer.finish().bytes,
  ]);
  assert.deepEqual(await decodeParquet(bytes, definition), [first, last]);
});
