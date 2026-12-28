import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  decodeParquet,
  decodeParquetFileRows,
  encodeParquet,
} from '../../dist/entrypoints/parquet.js';
import {
  openModularParquetFileReader,
  openParquetFileReader,
} from '../../dist/parquet/index.js';
import { sealParquet } from '../../dist/parquet/encryption.js';
import { parquetDecimalReader }
  from '../../dist/parquet/read/values/decimal.js';
import { compactStruct, readCompactStruct } from '../../dist/parquet/thrift.js';
import { bindPredicate } from '../../dist/predicate/index.js';
import { parquetWithoutFieldIds } from './parquet-fixtures.mjs';

const schema = (fields) => ({ type: 'struct', 'schema-id': 0, fields });
const key = { id: 3, name: 'old.key', type: 'decimal(15,3)', required: true };
const nested = {
  id: 2,
  name: 'inner',
  type: { type: 'struct', fields: [key] },
  required: true,
};
const outer = {
  id: 1,
  name: 'old.record',
  type: { type: 'struct', fields: [nested] },
  required: false,
};
const input = { 'old.record': { inner: { 'old.key': '123.456' } } };

function removeParquetFieldIds(bytes, ids) {
  bytes = Buffer.from(bytes);
  const trailer = Buffer.from(bytes.subarray(-8));
  const size = trailer.readUInt32LE(0);
  const start = bytes.length - size - trailer.length;
  const footer = readCompactStruct({
    view: new DataView(bytes.buffer, bytes.byteOffset + start, size),
    offset: 0,
  });
  for (const field of footer.field_2) {
    if (ids === undefined || ids.has(field.field_9)) {
      delete field.field_9;
    }
  }
  const encoded = compactStruct(footer);
  trailer.writeUInt32LE(encoded.length);
  return Buffer.concat([bytes.subarray(0, start), encoded, trailer]);
}

test('maps names in Parquet files without field IDs', async () => {
  const shape = schema([
    outer,
    { id: 9, name: 'count', type: 'int', required: true },
    {
      id: 4, name: 'list', required: false,
      type: {
        type: 'list', 'element-id': 5, element: 'int',
        'element-required': false,
      },
    },
    {
      id: 6, name: 'map', required: false,
      type: {
        type: 'map', 'key-id': 7, key: 'string', 'value-id': 8, value: 'int',
        'value-required': false,
      },
    },
  ]);
  const rows = [{
    ...input, count: 8, list: [21, null], map: new Map([['value', 34]]),
  }];
  const file = removeParquetFieldIds(encodeParquet(shape, rows));
  const nameMapping = [
    { names: ['count'], 'field-id': 9 },
    {
      names: ['old.record', 'renamed.record'], 'field-id': 1,
      fields: [{
        names: ['inner'], 'field-id': 2,
        fields: [{ names: ['old.key'], 'field-id': 3 }],
      }],
    },
    {
      names: ['list'], 'field-id': 4,
      fields: [{ names: ['element'], 'field-id': 5 }],
    },
    {
      names: ['map'], 'field-id': 6,
      fields: [
        { names: ['key'], 'field-id': 7 },
        { names: ['value'], 'field-id': 8 },
      ],
    },
  ];
  assert.deepEqual(await decodeParquet(file, shape, { nameMapping }), rows);
  const ranges = {
    size: file.length,
    async read(offset, length) {
      return file.subarray(offset, offset + length);
    },
  };
  for (const value of [8, 9]) {
    const predicate = bindPredicate(shape, {
      op: 'eq', column: 'count', value,
    });
    const decoded = await decodeParquetFileRows(ranges, shape, {
      nameMapping,
      parquetPruning: {
        fieldIds: predicate.fieldIds,
        mightMatch: predicate.mightMatch,
        onSkip() {},
      },
    });
    assert.deepEqual(decoded, value === 8 ? rows : []);
  }
  const conflicting = structuredClone(nameMapping);
  conflicting[1].fields[0].fields[0]['field-id'] = 7;
  await assert.rejects(
    decodeParquet(file, shape, { nameMapping: conflicting }),
    /name mapping would duplicate field ID 7/,
  );
});

test('maps each logical element of nested Parquet lists and maps', async () => {
  const list = (id, element) => ({
    type: 'list', 'element-id': id, element, 'element-required': false,
  });
  const map = (id, value) => ({
    type: 'map', 'key-id': id, key: 'string', 'value-id': id + 1, value,
    'value-required': false,
  });
  const shape = schema([
    {
      id: 1, name: 'matrix', required: false,
      type: list(2, list(3, 'int')),
    },
    {
      id: 4, name: 'samples', required: false,
      type: list(5, map(6, list(8, 'int'))),
    },
  ]);
  const rows = [
    {
      matrix: [[1, null], [], null, [2]],
      samples: [
        new Map([['x', [3, null]], ['y', null], ['z', []]]),
        null, new Map(),
      ],
    },
    { matrix: [], samples: [] },
    { matrix: null, samples: null },
  ];
  const mapped = (name, id, fields) => ({
    names: [name], 'field-id': id, ...(fields && { fields }),
  });
  const nameMapping = [
    mapped('matrix', 1, [mapped('element', 2, [mapped('element', 3)])]),
    mapped('samples', 4, [
      mapped('element', 5, [
        mapped('key', 6),
        mapped('value', 7, [mapped('element', 8)]),
      ]),
    ]),
  ];
  const encoded = encodeParquet(shape, rows);
  const file = removeParquetFieldIds(encoded);
  assert.deepEqual(await decodeParquet(file, shape, { nameMapping }), rows);
  const source = {
    size: file.length,
    async read(start, length) {
      return file.subarray(start, start + length);
    },
  };
  const loaded = await decodeParquetFileRows(source, shape, { nameMapping });
  assert.deepEqual(loaded, rows);

  const conflicting = structuredClone(nameMapping);
  conflicting[1].fields[0].fields[1].fields[0]['field-id'] = 3;
  await assert.rejects(
    decodeParquet(file, shape, { nameMapping: conflicting }),
    /name mapping would duplicate field ID 3/,
  );
  const stored = await decodeParquet(encoded, shape, {
    nameMapping: conflicting,
  });
  assert.deepEqual(stored, rows);
});

test('ignores name mappings for files with partial field IDs', async () => {
  const shape = schema([
    { id: 1, name: 'id', type: 'long', required: true },
    {
      id: 2, name: 'tags', required: false,
      type: {
        type: 'list', 'element-id': 3, element: 'string',
        'element-required': false,
      },
    },
    {
      id: 4, name: 'props', required: false,
      type: {
        type: 'map', 'key-id': 5, key: 'string', 'value-id': 6, value: 'int',
        'value-required': false,
      },
    },
    { id: 9, name: 'added', type: 'string', required: false },
  ]);
  const rows = [
    {
      id: 1n, tags: ['east', 'coastal'],
      props: new Map([['pop', 8_336_817]]), added: 'mapped',
    },
    {
      id: 2n, tags: ['west', null],
      props: new Map([['area', 1_572], ['pop', null]]), added: 'mapped',
    },
  ];
  const file = removeParquetFieldIds(
    encodeParquet(shape, rows), new Set([3, 5, 6, 9]),
  );
  const nameMapping = [
    { names: ['id'], 'field-id': 1 },
    {
      names: ['tags'], 'field-id': 2,
      fields: [{ names: ['element'], 'field-id': 3 }],
    },
    {
      names: ['props'], 'field-id': 4,
      fields: [
        { names: ['key'], 'field-id': 5 },
        { names: ['value'], 'field-id': 6 },
      ],
    },
    { names: ['added'], 'field-id': 9 },
  ];
  assert.deepEqual(
    await decodeParquet(file, shape, { nameMapping }),
    [
      { id: 1n, tags: null, props: null, added: null },
      { id: 2n, tags: null, props: null, added: null },
    ],
  );
});

test('checks precision on the unscaled coefficient for Parquet decimals', () => {
  const read = parquetDecimalReader('decimal(3,2)', 3, 2);
  assert.equal(read(999n), '9.99');
  assert.equal(read(Uint8Array.of(0xfc, 0x19)), '-9.99');
  assert.equal(read(0n), '0.00');
  assert.throws(() => read(1000n), /10\.00 exceeds the precision/);
  assert.throws(() => read(-1000n), /-10\.00 exceeds the precision/);
});

test(
  'discovers Parquet key leaves by stored ID through optional structs',
  async () => {
    const other = { id: 4, name: 'other', type: 'int', required: true };
    const stored = {
      ...outer,
      type: {
        type: 'struct',
        fields: [{ ...nested, type: { type: 'struct', fields: [key, other] } }],
      },
    };
    const fields = [
      stored,
      {
        id: 5,
        name: 'items',
        required: false,
        type: {
          type: 'list',
          'element-id': 6,
          element: 'int',
          'element-required': true,
        },
      },
      {
        id: 7,
        name: 'entries',
        required: false,
        type: {
          type: 'map',
          'key-id': 8,
          'value-id': 9,
          key: 'string',
          value: 'long',
          'value-required': false,
        },
      },
    ];
    const bytes = encodeParquet(schema(fields), [
      { 'old.record': null, items: [7], entries: {} },
      {
        'old.record': { inner: { 'old.key': '123.456', other: 11 } },
        items: [],
        entries: { label: 99n },
      },
    ]);
    const rows = await decodeParquet(bytes, schema([]), {
      nameMapping: [{ names: ['old.record'], 'field-id': 99 }],
      resolveSchema(typeOf, pathOf) {
        assert.equal(typeOf([1, 2, 3]), key.type);
        assert.deepEqual(pathOf(3), [outer, nested, key]);
        for (const id of [1, 2, 5, 6, 7, 8, 9, 99]) {
          assert.equal(pathOf(id), undefined);
        }
        return schema([pathOf(3)[0]]);
      },
    });
    assert.deepEqual(rows, [{ 'old.record': null }, input]);
  },
);

test(
  'discovers mapped and encrypted stored fields without reading additional Parquet ranges',
  async () => {
    const mapped = { id: 11, name: 'old_key', type: 'long', required: true };
    const encrypted = sealParquet(encodeParquet(schema([outer]), [input]), {
      keyLength: 16,
    });
    for (const { bytes, open, mapping, id, path } of [
      {
        bytes: parquetWithoutFieldIds({ old_key: 7n }),
        open: openParquetFileReader,
        mapping: [{ names: ['old_key'], 'field-id': mapped.id }],
        id: mapped.id,
        path: [mapped],
      },
      {
        bytes: encrypted.bytes,
        open: (file) =>
          openModularParquetFileReader(
            file,
            encrypted.keyMetadata,
            'encrypted-keys',
          ),
        id: key.id,
        path: [outer, nested, key],
      },
    ]) {
      const ranges = [];
      const file = {
        size: bytes.length,
        async read(offset, length) {
          ranges.push([offset, length]);
          return bytes.subarray(offset, offset + length);
        },
      };
      const read = await open(file);
      const footerRanges = ranges.slice();
      let calls = 0;
      const batches = await Array.fromAsync(
        read(schema([]), {
          ...(mapping && { nameMapping: mapping }),
          resolveSchema(typeOf, pathOf) {
            calls++;
            assert.equal(
              typeOf(path.map((field) => field.id)),
              path.at(-1).type,
            );
            assert.deepEqual(pathOf(id), path);
            return null;
          },
        }),
      );
      assert.equal(calls, 1);
      assert.deepEqual(batches, []);
      assert.deepEqual(ranges, footerRanges);
    }
  },
);
