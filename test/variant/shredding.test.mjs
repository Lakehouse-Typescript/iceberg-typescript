import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { parquetMetadata } from '../parquet/parquet-fixtures.mjs';
import { parquetSchema } from '../../dist/parquet/schema.js';
import { ParquetBatchEncoder } from '../../dist/parquet/write/index.js';
import {
  decodeParquet,
  encodeParquet,
} from '../../dist/entrypoints/parquet.js';
import { encodeVariant } from '../../dist/entrypoints/variant.js';
import { LocalTable } from '../../dist/entrypoints/table.js';
import { localFileIO } from '../../dist/entrypoints/storage.js';
import { encodeVariantObject } from '../../dist/variant/index.js';
import { signedBytes } from '../../dist/values/index.js';
import {
  fixtureEncryption as encryption,
  fixtureMasterKeyId,
} from '../encryption/encryption-fixture.mjs';
import {
  comparable,
  compareRows,
  enabled,
  int,
  raw,
  rowsOf,
  schema,
  short,
  variant,
} from './shredding-fixture.mjs';

const variantNode = (bytes) =>
  parquetSchema(parquetMetadata(bytes)).children.find(
    (field) => field.element.name === 'payload',
  );

const child = (node, name) =>
  node.children.find((entry) => entry.element.name === name);

function array(values) {
  const offsets = [0];
  for (const value of values) {
    offsets.push(offsets.at(-1) + value.length);
  }
  assert.ok(offsets.at(-1) < 256);
  return Uint8Array.of(
    3,
    values.length,
    ...offsets,
    ...values.flatMap((value) => [...value]),
  );
}

function objectFactory(names) {
  const offsets = [0];
  const strings = Buffer.from(names.join(''), 'utf8');
  for (const name of names) {
    offsets.push(offsets.at(-1) + Buffer.byteLength(name, 'utf8'));
  }
  const dictionary = Uint8Array.of(1, names.length, ...offsets, ...strings);
  const object = (entries) =>
    encodeVariantObject(
      new Map(
        entries.map(([name, bytes]) => [
          name,
          { id: names.indexOf(name), bytes },
        ]),
      ),
    );
  return { dictionary, object };
}

test(
  'Parquet infers a typed Variant leaf from a bounded sample and retains exact fallback values',
  async () => {
    const values = [
      variant(int(3, -9, 1)),
      variant(int(6, 9_007_199_254_740_993n, 8)),
      null,
      variant(raw(0)),
      variant(short('outlier')),
      variant(int(6, -9_223_372_036_854_775_808n, 8)),
    ];
    const rows = rowsOf(values);
    const bytes = encodeParquet(schema, rows, {
      ...enabled,
      'write.parquet.variant-inference-buffer-size': '2',
    });
    const field = variantNode(bytes);
    assert.deepEqual(field.element.logical_type, {
      type: 'VARIANT',
      specification_version: 1,
    });
    assert.deepEqual(
      field.children.map((node) => node.element.name),
      ['metadata', 'value', 'typed_value'],
    );
    assert.equal(child(field, 'typed_value').element.type, 'INT64');
    const [group] = parquetMetadata(bytes).row_groups;
    const last = group.columns.at(-1).meta_data;
    assert.equal(last.statistics.null_count, 4n);
    assert.deepEqual(
      compareRows(await decodeParquet(bytes, schema)),
      compareRows(rows),
    );
    assert.equal(
      variantNode(encodeParquet(schema, rows, enabled)).children.length,
      2,
    );
    assert.equal(variantNode(encodeParquet(schema, rows)).children.length, 2);
    assert.throws(
      () =>
        encodeParquet(schema, rows, {
          ...enabled,
          'write.parquet.variant-inference-buffer-size': '0',
        }),
      /Invalid property write.parquet.variant-inference-buffer-size/,
    );
  },
);

test(
  'Parquet shreds Variant objects and arrays and keeps unknown fields and value types in the binary column',
  async () => {
    const { dictionary, object } = objectFactory([
      'items',
      'detail',
      'a.b',
      '__proto__',
      'rare',
      'outlier',
    ]);
    const entry = (count, label) =>
      object([
        ['a.b', int(5, count, 4)],
        ['__proto__', short(label)],
      ]);
    const first = object([
      ['items', array([entry(1, 'one'), raw(0), entry(2, 'two')])],
      ['detail', entry(3, 'three')],
    ]);
    const later = object([
      [
        'items',
        array([
          object([
            ['a.b', short('unexpected')],
            ['outlier', int(3, 5, 1)],
          ]),
          raw(0),
        ]),
      ],
      ['detail', object([['a.b', raw(0)]])],
      ['rare', short('tail')],
    ]);
    const rows = rowsOf([
      variant(first, dictionary),
      variant(later, dictionary),
      variant(object([]), dictionary),
      variant(array([]), dictionary),
      null,
    ]);
    const bytes = encodeParquet(schema, rows, {
      ...enabled,
      'write.parquet.variant-inference-buffer-size': '1',
      'parquet.enable.dictionary': 'false',
    });
    const typed = child(variantNode(bytes), 'typed_value');
    assert.deepEqual(
      typed.children.map((node) => node.element.name),
      ['detail', 'items'],
    );
    assert.equal(child(typed, 'detail').element.repetition_type, 'REQUIRED');
    const detail = child(child(typed, 'detail'), 'typed_value');
    assert.deepEqual(
      detail.children.map((node) => node.element.name),
      ['__proto__', 'a.b'],
    );
    const list = child(child(typed, 'items'), 'typed_value');
    assert.equal(list.element.logical_type.type, 'LIST');
    assert.equal(
      list.children[0].children[0].element.repetition_type,
      'REQUIRED',
    );
    assert.deepEqual(
      compareRows(await decodeParquet(bytes, schema)),
      compareRows(rows),
    );
  },
);

test(
  'Parquet round-trips each shredded Variant primitive and preserves exact decimal scales and floating bits',
  async () => {
    const float = (type, width, value) => {
      const bytes = Buffer.alloc(width);
      if (width === 4) {
        bytes.writeFloatLE(value);
      } else {
        bytes.writeDoubleLE(value);
      }
      return raw(type, bytes);
    };
    const decimal = (type, value, width, scale) =>
      raw(type, [scale, ...signedBytes(value, width).reverse()]);
    const samples = [
      [raw(1), raw(2)],
      [int(3, -10, 1)],
      [int(4, -200, 2)],
      [int(5, -50_000, 4)],
      [int(6, 9_007_199_254_740_993n, 8)],
      [float(7, 8, -0), float(7, 8, 0), raw(7, [1, 0, 0, 0, 0, 0, 248, 127])],
      [decimal(8, -12345678n, 4, 3), decimal(8, 12345n, 4, 2)],
      [decimal(9, 90123456789012345n, 8, 2)],
      [decimal(10, -12345678901234567890123456789012345678n, 16, 2)],
      [int(11, -1, 4)],
      [int(12, -9_007_199_254_740_993n, 8)],
      [int(13, 123n, 8)],
      [float(14, 4, 1.5)],
      [raw(15, [3, 0, 0, 0, 1, 0, 255])],
      [short('東京')],
      [int(17, 86_399_999_999n, 8)],
      [int(18, 9_007_199_254_740_993n, 8)],
      [int(19, -9_007_199_254_740_993n, 8)],
      [raw(20, Buffer.from('00112233445566778899aabbccddeeff', 'hex'))],
    ];
    for (const values of samples) {
      const rows = rowsOf(
        Array.from({ length: 24 }, (_, index) =>
          variant(values[index % values.length]),
        ),
      );
      const bytes = encodeParquet(schema, rows, enabled);
      assert.ok(
        child(variantNode(bytes), 'typed_value'),
        `Variant header ${values[0][0]}`,
      );
      assert.deepEqual(
        compareRows(await decodeParquet(bytes, schema)),
        compareRows(rows),
        `Variant header ${values[0][0]}`,
      );
    }
  },
);

test('a rejected first Parquet batch does not select a Variant layout', async (
  ) => {
  const writer = new ParquetBatchEncoder(schema, enabled);
  assert.equal(
    writer.append(rowsOf([encodeVariant('discarded')]), 1n),
    undefined,
  );
  const expected = rowsOf([encodeVariant({ count: 1n })]);
  const written = writer.append(expected);
  const bytes = Buffer.concat([written.bytes, writer.finish().bytes]);
  const typed = child(variantNode(bytes), 'typed_value');
  assert.ok(child(typed, 'count'));
  assert.deepEqual(
    compareRows(await decodeParquet(bytes, schema)),
    compareRows(expected),
  );
});

test(
  'one Parquet file keeps its Variant layout across rolling input buffers',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-variant-rolling-'));
    t.after(() => rm(dir, { recursive: true, force: true }));
    const empty = await LocalTable.create(dir, schema, {
      formatVersion: 3,
      properties: {
        ...enabled,
        'write.parquet.variant-inference-buffer-size': '1',
      },
    });
    const first = { id: 0n, payload: encodeVariant({ count: 1n }) };
    const late = {
      id: 100_000n,
      payload: encodeVariant({ count: 'unknown', extra: true }),
    };
    const last = { id: 100_001n, payload: encodeVariant('scalar') };
    function* input() {
      yield first;
      for (let id = 1n; id < late.id; id++) {
        yield { id, payload: null };
      }
      yield late;
      yield last;
    }
    const table = await empty.append(input());
    const files = await table.planFiles();
    assert.equal(files.length, 1);
    const { file } = files[0];
    assert.equal(file.recordCount, 100_002n);
    assert.ok(file.splitOffsets.length >= 2);
    const typed = child(
      variantNode(await localFileIO.read(file.path)),
      'typed_value',
    );
    assert.ok(child(typed, 'count'));
    assert.equal(child(typed, 'extra'), undefined);
    assert.deepEqual(
      compareRows(
        await Array.fromAsync(
          table.scan({
            where: {
              op: 'in',
              column: 'id',
              values: [first.id, late.id, last.id],
            },
          }),
        ),
      ),
      compareRows([first, late, last]),
    );
  },
);

test(
  'encrypted table appends and compaction preserve shredded Variants, deletes, and v3 row IDs',
  async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'iceberg-variant-shredding-'));
    t.after(() => rm(dir, { recursive: true, force: true }));
    let table = await LocalTable.create(dir, schema, {
      formatVersion: 3,
      properties: {
        ...enabled,
        'encryption.key-id': fixtureMasterKeyId,
      },
    });
    const values = rowsOf([
      variant(int(6, 9_007_199_254_740_993n, 8)),
      variant(int(6, 123n, 8)),
      null,
    ]);
    table = await table.append(values, { encryption });
    const [{ file }] = await table.planFiles({ encryption });
    assert.equal(
      Buffer.from(await localFileIO.readRange(file.path, 0n, 4)).toString(),
      'PARE',
    );
    table = await table.deletePositions([{ path: file.path, position: 1n }], {
      encryption,
    });
    const scan = async (current) =>
      (await Array.fromAsync(current.scan({ encryption, lineage: true }))).map(
        (row) => [
          ...compareRows([row])[0],
          row._row_id,
          row._last_updated_sequence_number,
        ],
      );
    const expected = [
      [0n, comparable(values[0].payload), 0n, 1n],
      [2n, null, 2n, 1n],
    ];
    assert.deepEqual(await scan(table), expected);
    table = await table.compact({
      selection: { rewriteAll: true },
      encryption,
    });
    assert.deepEqual(await scan(table), expected);
  },
);
