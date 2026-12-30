import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  parquetFixture,
  parquetMetadata,
  parquetV1Page,
  parquetWithoutPageIndexes,
  readOffsetIndex,
} from '../parquet-fixtures.mjs';
import {
  decodeParquet,
  decodeParquetFile,
  decodeParquetFileRows,
  encodeParquet,
} from '../../../dist/entrypoints/parquet.js';
import {
  parquetBinaryCursor, parquetUniformBinaryChunk,
} from '../../../dist/parquet/read/pages/binary.js';
import {
  flatParquetColumnDecoder,
} from '../../../dist/parquet/read/pages/index.js';
import { compactStruct } from '../../../dist/parquet/thrift.js';
import { parquetSchema } from '../../../dist/parquet/schema.js';
import {
  readParquetDeltaInt32, readParquetDeltaInt64, unpackParquetBits32,
  validateDeltaByteLengths,
} from '../../../dist/parquet/read/encoding/packed.js';
import { ParquetReadCursor } from '../../../dist/parquet/read/file/cursor.js';
import { dictionaryIndexes, dictionaryValues, readIntDictionary }
  from '../../../dist/parquet/read/encoding/dictionary.js';
import { writeRleBitPackedHybrid }
  from '../../../dist/parquet/hybrid-encoding.js';
import {
  parquetCompressors,
  parquetDecodedValueReader,
  decompressParquetValues,
  parquetPrimitiveReader,
  readParquetPlain,
} from '../../../dist/parquet/read/values/index.js';
import { IcebergError } from '../../../dist/errors.js';
import { typedParquetRowCursor }
  from '../../../dist/parquet/read/values/row-cursor.js';
import { parquetGroupRetention }
  from '../../../dist/parquet/read/scan/group-retention.js';
import { retainGroupColumns }
  from '../../../dist/parquet/read/scan-cache-columns.js';
import { createReadAheadBufferBudget }
  from '../../../dist/io/read/ahead-budget.js';
import { copyUtf8Spans, packUtf8, packUtf8Dictionary, unpackUtf8 }
  from '../../../dist/rows/packed-utf8.js';
import { writeDeltaInt64 } from '../../../dist/parquet/delta.js';
import { ByteWriter } from '../../../dist/parquet/write/pages/byte-writer.js';

test('projects plain and dictionary Parquet FLOAT16 as Iceberg float', async () => {
  const schema = {
    type: 'struct',
    'schema-id': 0,
    fields: [{ id: 1, name: 'value', type: 'float', required: true }],
  };
  const physical = [{
    field_1: 7,
    field_2: 2,
    field_3: 0,
    field_4: 'value',
    field_9: 1,
    field_10: { field_15: {} },
  }];
  const values = Buffer.from([0x00, 0x3e, 0x00, 0x80, 0x00, 0x7e]);
  const dictionary = Buffer.concat([
    compactStruct({
      field_1: 2,
      field_2: values.length,
      field_3: values.length,
      field_7: { field_1: 3, field_2: 0 },
    }),
    values,
  ]);
  const variants = [
    { pages: [parquetV1Page(values, 3)] },
    { pages: [parquetV1Page(Buffer.of(2, 3, 0x24, 0), 3, 8)], dictionary },
  ];
  for (const variant of variants) {
    const bytes = parquetFixture(
      physical, [{ path: ['value'], type: 7, ...variant }], 3,
    );
    const expected = [{ value: 1.5 }, { value: -0 }, { value: NaN }];
    assert.deepEqual(await decodeParquet(bytes, schema), expected);
    const source = {
      size: bytes.length,
      async read(offset, length) {
        return bytes.subarray(offset, offset + length);
      },
    };
    assert.deepEqual(
      await Array.fromAsync(decodeParquetFile(source, schema)), expected,
    );
  }
});

test('decodes Parquet unsigned integers, UUIDs, and FLOAT16 edge values', () => {
  const decode = (element) => {
    const reader = parquetDecodedValueReader(element);
    assert.ok(reader);
    return reader;
  };
  assert.equal(decode({ converted_type: 'UINT_32' })(-1), 0xffff_ffff);
  assert.equal(
    decode({ converted_type: 'UINT_64' })(-1n), 0xffff_ffff_ffff_ffffn,
  );
  assert.equal(
    decode({ logical_type: { type: 'STRING' } })(Buffer.from('text')),
    'text',
  );
  assert.equal(
    decode({ logical_type: { type: 'UUID' } })(Buffer.alloc(16, 0)),
    '00000000-0000-0000-0000-000000000000',
  );

  const half = decode({ logical_type: { type: 'FLOAT16' } });
  const fromBits = (bits) => Buffer.of(bits & 255, bits >>> 8);
  assert.equal(half(fromBits(0x3c00)), 1);
  assert.equal(half(fromBits(0x0001)), 2 ** -24);
  assert.equal(half(fromBits(0x8000)), -0);
  assert.equal(half(fromBits(0x7c00)), Infinity);
  assert.equal(half(fromBits(0xfc00)), -Infinity);
  assert.ok(Number.isNaN(half(fromBits(0x7c01))));

  assert.throws(() => decode({ converted_type: 'INTERVAL' }), {
    icebergCode: 'UNSUPPORTED_FEATURE',
  });
  assert.throws(() => half(Buffer.of(0)), { icebergCode: 'CORRUPT_DATA' });
});

test('converts Parquet date, time, and timestamp units', () => {
  const read = (element, target) => parquetPrimitiveReader(element, target);
  assert.equal(read({
    type: 'INT32', logical_type: { type: 'DATE' },
  }, 'timestamp')(2), 172_800_000_000n);
  assert.equal(read({
    type: 'INT32', converted_type: 'DATE',
  }, 'timestamp_ns')(2), 172_800_000_000_000n);
  assert.equal(read({
    type: 'INT32', converted_type: 'TIME_MILLIS',
  }, 'time')(2), 2_000n);
  assert.equal(read({
    type: 'INT64', logical_type: {
      type: 'TIMESTAMP', unit: 'MILLIS', isAdjustedToUTC: true,
    },
  }, 'timestamp_ns')(2n), 2_000_000n);
  assert.equal(read({
    type: 'INT64', converted_type: 'TIMESTAMP_MILLIS',
  }, 'timestamp')(2n), 2_000n);
  assert.equal(read({
    type: 'INT64', converted_type: 'TIMESTAMP_MICROS',
  }, 'timestamp_ns')(2n), 2_000n);
  assert.equal(read({
    type: 'INT64', logical_type: {
      type: 'TIMESTAMP', unit: 'NANOS', isAdjustedToUTC: false,
    },
  }, 'timestamp')(2_001n), 2n);
  assert.equal(read({
    type: 'INT64', logical_type: {
      type: 'TIMESTAMP', unit: 'NANOS', isAdjustedToUTC: false,
    },
  }, 'timestamp_ns')(2_001n), 2_001n);
  assert.equal(read({
    type: 'INT64', logical_type: {
      type: 'TIMESTAMP', unit: 'MICROS', isAdjustedToUTC: false,
    },
  }, 'timestamp_ns')(2n), 2_000n);
});

test('routes Parquet values through matching logical and legacy annotations', () => {
  const read = (element, target) => parquetPrimitiveReader(element, target);
  const u32 = parquetDecodedValueReader({ converted_type: 'UINT_32' });
  const u64 = parquetDecodedValueReader({ converted_type: 'UINT_64' });
  assert.throws(() => u32('1'), { icebergCode: 'CORRUPT_DATA' });
  assert.throws(() => u64(1), { icebergCode: 'CORRUPT_DATA' });
  assert.equal(parquetDecodedValueReader({ logical_type: {
    type: 'INTEGER', bitWidth: 32, isSigned: false,
  } })(-1), 0xffff_ffff);
  assert.equal(parquetDecodedValueReader({ logical_type: {
    type: 'INTEGER', bitWidth: 64, isSigned: false,
  } })(-1n), 0xffff_ffff_ffff_ffffn);

  const int96 = parquetDecodedValueReader({ type: 'INT96' });
  assert.throws(() => int96(1), { icebergCode: 'CORRUPT_DATA' });
  assert.equal(typeof int96(0n), 'bigint');
  assert.equal(read({ type: 'INT96' }, 'timestamp')(1_001n), 1n);
  assert.equal(read({ type: 'INT96' }, 'timestamp_ns')(1_001n), 1_001n);
  assert.throws(() => read({ type: 'INT96' }, 'timestamp')(1), {
    icebergCode: 'CORRUPT_DATA',
  });

  assert.equal(read({ type: 'INT32', logical_type: {
    type: 'TIME', unit: 'MILLIS', isAdjustedToUTC: false,
  } }, 'time')(3), 3_000n);
  assert.equal(read({ type: 'INT32', logical_type: {
    type: 'TIME', unit: 'MICROS', isAdjustedToUTC: false,
  } }, 'time')(3), 3n);

  const string = read({ type: 'BYTE_ARRAY', logical_type: { type: 'STRING' } },
    'string');
  assert.equal(string('value'), 'value');
  assert.equal(string(Buffer.from('value')), 'value');
  assert.equal(read({ type: 'BYTE_ARRAY' }, 'string')('value'), 'value');
  const binary = read({ type: 'BYTE_ARRAY' }, 'binary');
  assert.deepEqual(binary('value'), Buffer.from('value'));
  assert.deepEqual(binary(Uint8Array.of(1, 2)), Uint8Array.of(1, 2));
  assert.equal(binary(null), null);

  const uuid = read({ type: 'FIXED_LEN_BYTE_ARRAY', type_length: 16 }, 'uuid');
  assert.equal(uuid(Buffer.alloc(16)), '00000000-0000-0000-0000-000000000000');
  assert.deepEqual(
    read({ type: 'BYTE_ARRAY', logical_type: { type: 'GEOMETRY' } },
      'geometry')(Uint8Array.of(1, 2)),
    Uint8Array.of(1, 2),
  );
  assert.throws(() => read({ type: 'INT32' }, 'geometry')(1), {
    icebergCode: 'UNSUPPORTED_FEATURE',
  });

  const decimal = read({ type: 'INT32', logical_type: {
    type: 'DECIMAL', precision: 9, scale: 2,
  } }, 'decimal(9,2)');
  assert.equal(decimal(123), '1.23');
  assert.throws(() => read({ type: 'INT32', converted_type: 'DECIMAL',
    precision: 9, scale: 2 }, 'decimal(9,3)')(123), {
    icebergCode: 'UNSUPPORTED_FEATURE',
  });
});

test('rejects malformed Parquet PLAIN sizes and wraps codec failures', () => {
  assert.equal(readParquetPlain(Uint8Array.of(1, 2, 3), 'BYTE_ARRAY', 1),
    undefined);
  assert.equal(readParquetPlain(Uint8Array.of(2, 0, 0, 0, 1),
    'BYTE_ARRAY', 1), undefined);
  assert.equal(readParquetPlain(new Uint8Array(), 'FIXED_LEN_BYTE_ARRAY', 0),
    undefined);
  assert.equal(readParquetPlain(new Uint8Array(), 'FIXED_LEN_BYTE_ARRAY', 0, 0),
    undefined);
  assert.equal(readParquetPlain(new Uint8Array(), 'FIXED_LEN_BYTE_ARRAY', 1, 1),
    undefined);
  assert.equal(readParquetPlain(new Uint8Array(11), 'INT96', 1), undefined);
  assert.equal(readParquetPlain(new Uint8Array(2), 'BOOLEAN', 1), undefined);
  assert.equal(readParquetPlain(new Uint8Array(3), 'INT32', 1), undefined);
  assert.deepEqual(readParquetPlain(Uint8Array.of(5), 'BOOLEAN', 3),
    [true, false, true]);
  assert.deepEqual(readParquetPlain(new Uint8Array(12), 'INT96', 1), [0n]);
  assert.deepEqual(readParquetPlain(new Uint8Array(8), 'INT64', 1),
    BigInt64Array.of(0n));
  assert.deepEqual(readParquetPlain(new Uint8Array(4), 'FLOAT', 1),
    Float32Array.of(0));
  assert.deepEqual(readParquetPlain(new Uint8Array(8), 'DOUBLE', 1),
    Float64Array.of(0));

  const incomplete = new ByteWriter();
  for (let index = 0; index < 511; index++) {
    const value = index === 0 ? Buffer.from('é') : Buffer.of(97);
    incomplete.appendUint32(value.length);
    incomplete.appendBytes(value);
  }
  incomplete.appendBytes(Uint8Array.of(1, 2));
  assert.equal(readParquetPlain(
    incomplete.getBytes(), 'BYTE_ARRAY', 512, undefined, true,
  ), undefined);

  const bytes = Uint8Array.of(1, 2);
  assert.equal(decompressParquetValues(bytes, 2, 'UNCOMPRESSED', {}), bytes);
  assert.deepEqual(
    decompressParquetValues(Uint8Array.of(1, 0, 42), 1, 'SNAPPY', {}),
    Uint8Array.of(42),
  );
  assert.equal(decompressParquetValues(bytes, 2, 'GZIP', {}), undefined);
  assert.throws(() => decompressParquetValues(bytes, 2, 'GZIP', {
    GZIP: () => { throw new Error('bad gzip'); },
  }), { icebergCode: 'CORRUPT_DATA', message: /Invalid compressed/ });
  assert.throws(() => decompressParquetValues(bytes, 2, 'GZIP', {
    GZIP: () => { throw new IcebergError('CORRUPT_DATA', 'bad parquet'); },
  }), { icebergCode: 'CORRUPT_DATA', message: 'bad parquet' });
});

test('copies nullable dictionary spans and counts retained dictionary bytes',
  () => {
    const strings = ['', 'alpha', 'é', '花束🌿'];
    const ids = Array.from({ length: 4_097 }, (_, row) =>
      row % 7 === 0 || (row >= 515 && row < 701) ? -1 : row % strings.length,
    );
    const definitions = Uint8Array.from(ids, (id) => Number(id >= 0));
    const indexes = Uint16Array.from(ids.filter((id) => id >= 0));
    const expected = ids.map((id) => id < 0 ? null : strings[id]);
    const dictionary = packUtf8(strings, 'label');
    const packed = packUtf8Dictionary(
      dictionary, indexes, ids.length, definitions, Infinity, 'Parquet',
    );
    assert.ok(packed);
    const start = 137;
    const end = 1_067;
    function middle() {
      return copyUtf8Spans([{ packed, start, end }], end - start);
    }
    const slice = middle();
    assert.deepEqual(unpackUtf8(slice), expected.slice(start, end));
    slice.data.fill(0);
    assert.deepEqual(unpackUtf8(middle()), expected.slice(start, end));
    const cached = retainGroupColumns(new Map([['label', [{
      columnName: 'label', rowStart: 0, rowEnd: ids.length, utf8: true,
      packedUtf8: packed,
      get columnData() { return unpackUtf8(packed); },
    }]]]), true, 0, 0);
    assert.equal(cached.utf8.get('label')[0].packed, packed);
    assert.ok(Object.getOwnPropertyDescriptor(packed, 'data').get);
    assert.ok(Object.getOwnPropertyDescriptor(packed, 'valueOffsets').get);

    const buffers = new Set([
      dictionary.data.buffer, dictionary.valueOffsets.buffer,
      indexes.buffer, packed.nullBitmap.buffer,
    ]);
    let bytes = (ids.length + 1) * Int32Array.BYTES_PER_ELEMENT +
      Buffer.byteLength(expected.join(''));
    for (const buffer of buffers) {
      bytes += buffer.byteLength;
    }
    const small = parquetGroupRetention(
      createReadAheadBufferBudget(bytes - 1), () => true,
    );
    assert.throws(() => small.retain(packed), {
      icebergCode: 'DATA_SIZE_LIMIT',
    });
    const budget = createReadAheadBufferBudget(bytes);
    const retention = parquetGroupRetention(budget, () => true);
    retention.retain(packed);
    assert.equal(budget.canReserve(1), false);
    assert.ok(Object.getOwnPropertyDescriptor(packed, 'data').get);
    assert.ok(Object.getOwnPropertyDescriptor(packed, 'valueOffsets').get);
    assert.deepEqual(unpackUtf8(middle()), expected.slice(start, end));
    retention.release();
    assert.equal(budget.canReserve(bytes), true);

    const second = packUtf8Dictionary(
      dictionary, indexes, ids.length, definitions, Infinity, 'Parquet',
    );
    const joined = copyUtf8Spans([
      { packed, start: 3_001, end: 4_097 },
      { packed: second, start: 137, end: 1_067 },
    ], 2_026);
    assert.deepEqual(unpackUtf8(joined), [
      ...expected.slice(3_001, 4_097), ...expected.slice(137, 1_067),
    ]);
    assert.ok(Object.getOwnPropertyDescriptor(packed, 'data').get);
    assert.ok(Object.getOwnPropertyDescriptor(second, 'data').get);
    assert.deepEqual(unpackUtf8(packed), expected);
  });

test('Parquet writes UTF-8 metadata lengths in bytes', () => {
  const expected = new ByteWriter(2);
  const actual = new ByteWriter(2);
  const names = [
    '', 'a\0b', 'a'.repeat(127), 'b'.repeat(128), 'c'.repeat(126) + 'é',
    '花束', '🌿', '\ufeff', '\udc00',
  ];
  for (const name of names) {
    const bytes = Buffer.from(name);
    expected.appendVarInt(bytes.length);
    expected.appendBytes(bytes);
    actual.appendUtf8WithLength(name);
  }
  assert.deepEqual(actual.getBytes(), expected.getBytes());
});

test('Parquet output buffers preserve bytes across both kinds of growth', () => {
  const writer = new ByteWriter(4, 16);
  const initial = writer.buffer;
  writer.appendUint32(0);
  writer.appendBytes(Uint8Array.of(3, 4, 5, 6));
  if (initial.resizable) {
    assert.equal(writer.buffer, initial);
  }
  writer.view.setUint32(0, 4, true);
  writer.appendBytes(Uint8Array.of(7, 8, 9, 10, 11, 12, 13, 14, 15));
  assert.notEqual(writer.buffer, initial);
  const result = writer.takeBuffer();
  assert.equal(result.resizable, false);
  assert.deepEqual([...new Uint8Array(result)], [
    4, 0, 0, 0, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15,
  ]);
});

test('Parquet typed rows respect each column page offset', () => {
  const names = ['__proto__', 'value'];
  const template = Object.fromEntries(names.map((name) => [name, null]));
  const columns = [
    {
      field: { type: 'int' },
      firstPage: 0,
      pages: [{
        rowStart: 2, rowEnd: 6, columnData: Int32Array.of(2, 3, 4, 5),
      }],
    },
    {
      field: { type: 'long' },
      firstPage: 0,
      pages: [{
        rowStart: 1, rowEnd: 6,
        columnData: BigInt64Array.of(9n, 10n, 11n, 12n, 13n),
      }],
    },
  ];
  const rows = typedParquetRowCursor(names, columns, template, 3, 6);
  assert.deepEqual([...Iterator.from(rows)], [
    { ['__proto__']: 3, value: 11n },
    { ['__proto__']: 4, value: 12n },
    { ['__proto__']: 5, value: 13n },
  ]);
  const incomplete = typedParquetRowCursor(names, columns, template, 0, 6);
  assert.equal(incomplete, undefined);
});

test('Parquet binary row cursors materialize only requested values', () => {
  const name = '__proto__';
  const first = Uint8Array.of(0, 1, 0, 0, 0, 1, 1, 0, 0, 0, 2).subarray(1);
  const second = Uint8Array.of(0, 0, 2, 0, 0, 0, 3, 4, 2, 0, 0, 0, 5, 6)
    .subarray(2);
  const pages = [
    parquetUniformBinaryChunk(name, 1, 3, { bytes: first, width: 1 }),
    parquetUniformBinaryChunk(name, 3, 5, { bytes: second, width: 2 }),
  ];
  for (const page of pages) {
    Object.defineProperty(page, 'columnData', {
      get() { throw new Error('Unexpected binary page materialization'); },
    });
  }
  const column = { field: { type: 'binary' }, firstPage: 0, pages };
  const rows = parquetBinaryCursor(name, column, 2, 4);
  assert.deepEqual([...Iterator.from(rows)], [
    { [name]: Uint8Array.of(2) }, { [name]: Uint8Array.of(3, 4) },
  ]);
  assert.equal(parquetBinaryCursor(name, column, 2, 6), undefined);
});

test('Parquet decodes short UTF-8 values with exact byte framing', () => {
  const examples = ['café', '花束', '🌿', '\ufeffZ', '\x01'];
  const text = Array.from({ length: 540 }, (_, index) => examples[index % 5]);
  function read(values, trailing = false) {
    const writer = new ByteWriter();
    for (const value of values) {
      const bytes = Buffer.from(value);
      writer.appendUint32(bytes.length);
      writer.appendBytes(bytes);
    }
    if (trailing) {
      writer.appendUint8(0);
    }
    return readParquetPlain(
      writer.getBytes(), 'BYTE_ARRAY', values.length, undefined, true,
    );
  }
  assert.deepEqual(read(text), text);
  for (const edge of ['', 'a\0b', 'x'.repeat(128)]) {
    const values = text.with(517, edge);
    assert.deepEqual(read(values), values);
  }
  assert.equal(read(text, true), undefined);
  assert.throws(
    () => read(text.with(512, [0xc3]).with(513, [0xa9])), TypeError,
  );
});

test('Parquet floating dictionaries preserve signed zero and NaN', async () => {
  const schema = {
    type: 'struct',
    'schema-id': 0,
    fields: [{ id: 1, name: 'score', type: 'double', required: false }],
  };
  const scores = [-0, 0.2, 0.4, 0.6, null, Infinity];
  const rows = Array.from({ length: 8192 }, (_, index) => ({
    score: scores[index % scores.length],
  }));
  const properties = { 'write.parquet.compression-codec': 'uncompressed' };
  const bytes = encodeParquet(schema, rows, properties);
  const [group] = parquetMetadata(bytes).row_groups;
  const { encodings } = group.columns[0].meta_data;
  assert.ok(encodings.includes('RLE_DICTIONARY'));
  assert.deepEqual(await decodeParquet(bytes, schema), rows);

  const mixed = rows.with(8100, { score: NaN }).with(8101, { score: 0 });
  assert.deepEqual(
    await decodeParquet(encodeParquet(schema, mixed, properties), schema),
    mixed,
  );
});

test('Parquet unpacks one- and two-bit values into unaligned byte ranges', () => {
  const count = 131;
  for (const width of [1, 2]) {
    const input = Uint8Array.from(
      { length: Math.ceil(width * count / 8) }, (_, index) => 13 * index,
    );
    const target = new Uint8Array(count + 8).fill(255);
    unpackParquetBits32(input, width, target.subarray(1), 2, count);
    const expected = new Uint8Array(count + 8).fill(255);
    for (let index = 0; index < count; index++) {
      const bit = index * width;
      const value = input[bit >>> 3] >>> (bit & 7);
      expected[index + 3] = value & ((1 << width) - 1);
    }
    assert.deepEqual(target, expected);
  }
});

test('Parquet preserves dictionary indexes at storage-width boundaries', () => {
  for (const [value, input] of [
    [256, Uint8Array.of(9, 2, 0, 1)],
    [65535, Uint8Array.of(16, 2, 255, 255)],
    [65536, Uint8Array.of(17, 2, 0, 0, 1)],
  ]) {
    const indexes = dictionaryIndexes(input, 1, value + 1);
    assert.equal(indexes[0], value);
    assert.throws(() => dictionaryValues(new Int32Array(value), indexes), {
      icebergCode: 'CORRUPT_DATA',
    });
  }
});

test('Parquet keeps unread indexes while expanding an integer dictionary', () => {
  for (const width of [1, 10, 17]) {
    const last = 1 << (width - 1);
    const dictionary = Int32Array.from({ length: last + 1 }, (_, i) => -i - 1);
    const indexes = Uint32Array.from({ length: 529 }, (_, i) => {
      if (i < 16) {
        return 0;
      }
      return i % 2 ? last : i % last;
    });
    const writer = new ByteWriter();
    writer.appendUint8(width);
    writeRleBitPackedHybrid(writer, indexes, width);
    const payload = writer.getBytes();
    assert.deepEqual(
      readIntDictionary(payload, indexes.length, dictionary),
      Int32Array.from(indexes, (index) => dictionary[index]),
    );
    assert.throws(() =>
      readIntDictionary(payload, indexes.length, dictionary.subarray(0, last)),
    { icebergCode: 'CORRUPT_DATA' });
  }
  assert.deepEqual(
    readIntDictionary(Uint8Array.of(0), 3, Int32Array.of(-1)),
    Int32Array.of(-1, -1, -1),
  );
  assert.throws(() => readIntDictionary(Uint8Array.of(1), 3, new Int32Array()),
    /Missing Parquet dictionary/);
  assert.throws(() => readIntDictionary(new Uint8Array(), 3, Int32Array.of(-1)),
    /Missing Parquet dictionary bit width/);
});

test('Parquet resolves a padded ten-bit integer dictionary run', () => {
  const dictionary = Int32Array.from({ length: 1009 }, (_, index) =>
    17 - index * 11,
  );
  const indexes = Uint32Array.from({ length: 513 }, (_, index) =>
    (index * 19) % (dictionary.length - 1),
  );
  indexes[indexes.length - 1] = dictionary.length - 1;
  const writer = new ByteWriter();
  writer.appendUint8(10);
  writeRleBitPackedHybrid(writer, indexes, 10);
  const payload = writer.getBytes();
  assert.deepEqual(
    readIntDictionary(payload, indexes.length, dictionary),
    Int32Array.from(indexes, (index) => dictionary[index]),
  );
  assert.throws(() => readIntDictionary(
    payload, indexes.length, dictionary.subarray(0, dictionary.length - 1),
  ), { icebergCode: 'CORRUPT_DATA' });
  assert.throws(() => readIntDictionary(
    payload.subarray(0, payload.length - 1), indexes.length, dictionary,
  ), { icebergCode: 'CORRUPT_DATA' });
});

test('Parquet verifies mixed-schema integer sequences', async () => {
  const schema = {
    type: 'struct',
    'schema-id': 0,
    fields: [
      { id: 1, name: 'id', type: 'int', required: true },
      { id: 2, name: 'city', type: 'string', required: false },
    ],
  };
  const rows = Array.from({ length: 513 }, (_, index) => ({
    id: 2147483647 - 17 * index,
    city: index % 4 ? '花束' : null,
  }));
  const options = { 'write.parquet.page-row-limit': '128' };
  const data = encodeParquet(schema, rows, options);
  assert.deepEqual(await decodeParquet(data, schema), rows);

  rows[257].id++;
  const irregular = encodeParquet(schema, rows, options);
  assert.deepEqual(await decodeParquet(irregular, schema), rows);
});

test('Parquet bounds reconstructed delta bytes across values', () => {
  const prefixes = Int32Array.of(0, 5);
  const lengths = Int32Array.of(5, 1);
  validateDeltaByteLengths(prefixes, lengths, 6, 11);
  assert.throws(() => validateDeltaByteLengths(prefixes, lengths, 6, 10), {
    icebergCode: 'DATA_SIZE_LIMIT',
  });
  assert.throws(() => validateDeltaByteLengths(prefixes, lengths, 5, 11), {
    icebergCode: 'CORRUPT_DATA',
  });
});

test('Parquet INT32 delta prefixes consume every padded miniblock', () => {
  const count = 291;
  const minimum = -79;
  for (let width = 0; width <= 32; width++) {
    const writer = new ByteWriter();
    writer.appendVarInt(128);
    writer.appendVarInt(4);
    writer.appendVarInt(count);
    let previous = 2_147_483_600;
    writer.appendZigZag(previous);
    const expected = [previous];
    const mask = 2 ** width - 1;
    let row = 1;
    while (row < count) {
      writer.appendZigZag(minimum);
      writer.appendBytes(new Uint8Array(4).fill(width));
      for (let mini = 0; mini < 4 && row < count; mini++) {
        let word = 0n;
        for (let index = 0; index < 32 && row < count; index++, row++) {
          const delta = row % 128 === 1 ? 0 :
            (Math.imul(row, -1_779_033_703) & mask) >>> 0;
          word |= BigInt(delta) << BigInt(width * index);
          previous = (previous + minimum + delta) | 0;
          expected.push(previous);
        }
        for (let byte = 0; byte < 4 * width; byte++) {
          writer.appendUint8(Number(word & 255n));
          word >>= 8n;
        }
      }
    }
    const bytes = writer.getBytes();
    for (const keep of [0, 1, 37, count]) {
      const cursor = new ParquetReadCursor(bytes);
      assert.deepEqual(readParquetDeltaInt32(cursor, count, keep),
        Int32Array.from(expected.slice(0, keep)));
      assert.equal(cursor.remaining, 0);
    }
    assert.throws(() => readParquetDeltaInt32(
      new ParquetReadCursor(bytes.subarray(0, -1)), count, 0,
    ), { icebergCode: 'CORRUPT_DATA' });
  }
});

test('Parquet INT64 deltas wrap across signed and unsigned word boundaries', () => {
  const base = 0x7fff_ffff_ffff_fffbn;
  const steps = [
    (i) => BigInt(i) * 7n,
    (i) => BigInt(i * 93 + (i % 5) * 101),
    (i) => BigInt(i * 193 + (i % 7)) * 0x1_ffff_ffffn,
  ];
  for (const delta of steps) {
    const input = BigInt64Array.from(
      { length: 291 }, (_, i) => base + delta(i),
    );
    const writer = new ByteWriter();
    writeDeltaInt64(writer, input);
    const reader = new ParquetReadCursor(writer.getBytes());
    assert.deepEqual(readParquetDeltaInt64(reader, input.length), input);
    assert.equal(reader.remaining, 0);
  }
});

test('Parquet bounds the depth of a flattened schema', () => {
  const group = { name: 'nested', num_children: 1 };
  const leaf = { name: 'value', type: 'INT32' };
  assert.equal(parquetSchema({ schema: [group, leaf] }).count, 2);
  assert.throws(
    () => parquetSchema({ schema: [...Array(129).fill(group), leaf] }),
    { icebergCode: 'DATA_SIZE_LIMIT' },
  );
});

test('Parquet binary rows own their values after a flat scan', async () => {
  const schema = {
    type: 'struct',
    'schema-id': 0,
    fields: [
      { id: 1, name: 'payload', type: 'binary', required: true },
      { id: 2, name: 'other', type: 'int', required: true },
    ],
  };
  const rows = [
    { payload: Uint8Array.of(12, 34, 56), other: 1234 },
    { payload: Uint8Array.of(78, 90), other: 5678 },
  ];
  for (const version of ['v1', 'v2']) {
    const encoded = encodeParquet(schema, rows, {
      'write.parquet.page-version': version,
      'write.parquet.compression-codec': 'uncompressed',
      'parquet.enable.dictionary': 'false',
    });
    const original = Uint8Array.from(encoded);
    const decoded = await decodeParquet(encoded, schema);
    assert.deepEqual(decoded, rows);
    new Uint8Array(decoded[0].payload.buffer).fill(0);
    assert.deepEqual(encoded, original);
    assert.deepEqual(await decodeParquet(encoded, schema), rows);
  }
});

test('Parquet validates uniform binary pages before exposing row views', async () => {
  const schema = {
    type: 'struct',
    'schema-id': 0,
    fields: [{ id: 1, name: 'payload', type: 'binary', required: true }],
  };
  const rows = Array.from({ length: 130 }, (_, index) => ({
    payload: Uint8Array.of(index, 255 - index, 0),
  }));
  function fixture(values) {
    const writer = new ByteWriter();
    for (const { payload } of values) {
      writer.appendUint32(payload.length);
      writer.appendBytes(payload);
    }
    return writer.getBytes();
  }
  function file(body) {
    const bytes = parquetFixture(
      [{ field_1: 6, field_3: 0, field_4: 'payload', field_9: 1 }],
      [{
        path: ['payload'], type: 6, pages: [parquetV1Page(body, rows.length)],
      }],
      rows.length,
    );
    return {
      bytes,
      size: bytes.length,
      async read(offset, length) {
        return bytes.subarray(offset, offset + length);
      },
    };
  }
  const good = file(fixture(rows));
  const decoded = await decodeParquet(good.bytes, schema);
  assert.deepEqual(decoded, rows);
  const original = Buffer.from(good.bytes);
  new Uint8Array(decoded[64].payload.buffer).fill(0);
  assert.deepEqual(good.bytes, original);

  const prefix = await decodeParquetFileRows(good, schema, { limit: 12 });
  assert.deepEqual(prefix, rows.slice(0, 12));
  assert.equal(prefix[0].payload.buffer.byteLength, 12 * 7);
  assert.deepEqual(await Array.fromAsync(
    decodeParquetFile(good, schema, { limit: 12 }),
  ), prefix);

  const variable = rows.with(64, { payload: Uint8Array.of(1, 2) })
    .with(65, { payload: Uint8Array.of(3, 4, 5, 6) });
  assert.deepEqual(await decodeParquet(file(fixture(variable)).bytes, schema),
    variable);
  const corrupted = fixture(rows);
  const lengths = new DataView(corrupted.buffer, corrupted.byteOffset);
  lengths.setUint32(64 * 7, 4, true);
  const bad = file(corrupted);
  await assert.rejects(decodeParquet(bad.bytes, schema), /PLAIN page length/);
  await assert.rejects(decodeParquetFileRows(bad, schema, { limit: 12 }),
    /PLAIN page length/);
});

for (const codec of ['uncompressed', 'snappy', 'zstd']) {
  const schema = {
    type: 'struct',
    'schema-id': 0,
    fields: [{ id: 1, name: 'id', type: 'int', required: true }],
  };
  const rows = Array.from({ length: 5000 }, (_, id) => ({ id: id % 8 }));
  for (const version of ['v1', 'v2']) {
    const title = `Parquet skips ${codec} ${version} payloads past the limit`;
    test(title, async () => {
      const indexed = encodeParquet(schema, rows, {
        'write.parquet.page-version': version,
        'write.parquet.page-row-limit': '1000',
        'write.parquet.compression-codec': codec,
        'write.parquet.encoding.column.id': 'plain',
      });
      const bytes = parquetWithoutPageIndexes(indexed);
      const meta = parquetMetadata(bytes);
      const column = meta.row_groups[0].columns[0].meta_data;
      const start = Number(column.data_page_offset);
      const end = start + Number(column.total_compressed_size);
      let decompressed = 0;
      const decompress = parquetCompressors[column.codec];
      const compressors = decompress ? {
        [column.codec](...args) {
          decompressed++;
          return decompress(...args);
        },
      } : {};
      const decode = flatParquetColumnDecoder(
        column, meta.schema[1], compressors,
      );
      const chunkBytes = bytes.subarray(start, end);
      const chunks = decode(chunkBytes, start, 0, rows.length, true, 5);
      assert.deepEqual(chunks.map((chunk) => chunk.rowEnd), [1000]);
      assert.equal(decompressed, decompress ? 1 : 0);
      const file = {
        size: bytes.length,
        async read(offset, length) {
          return bytes.subarray(offset, offset + length);
        },
      };
      assert.deepEqual(
        await decodeParquetFileRows(file, schema, { limit: 5 }),
        rows.slice(0, 5),
      );
      bytes[end - 1] ^= 1;
      assert.throws(
        () => decode(chunkBytes, start, 0, rows.length, true, 5),
        /Parquet page checksum mismatch/,
      );
      await assert.rejects(
        decodeParquetFileRows(file, schema, { limit: 5 }),
        /Parquet page checksum mismatch/,
      );
    });
  }
}

test('Parquet retains just the binary prefix and validates every value in its page', async () => {
  const schema = {
    type: 'struct',
    'schema-id': 0,
    fields: [{ id: 1, name: 'payload', type: 'binary', required: true }],
  };
  const head = Buffer.of(1, 0, 0, 0, 12);
  const tail = Buffer.alloc(204);
  tail.writeUInt32LE(200);
  const read = (payload) => {
    const bytes = parquetFixture(
      [{ field_1: 6, field_3: 0, field_4: 'payload', field_9: 1 }],
      [{ path: ['payload'], type: 6, pages: [parquetV1Page(payload, 2)] }],
      2,
    );
    return decodeParquetFileRows({
      size: bytes.length,
      async read(offset, length) {
        return bytes.subarray(offset, offset + length);
      },
    }, schema, { limit: 1 });
  };
  const [{ payload }] = await read(Buffer.concat([head, tail]));
  assert.deepEqual(payload, Uint8Array.of(12));
  assert.equal(payload.buffer.byteLength, head.length);

  tail.writeUInt32LE(201);
  await assert.rejects(
    read(Buffer.concat([head, tail])),
    /Invalid Parquet PLAIN page length/,
  );
});

test('Parquet checks dictionary indexes beyond the retained prefix', () => {
  const entries = Buffer.alloc(8);
  entries.writeInt32LE(21);
  entries.writeInt32LE(22, 4);
  const header = compactStruct({
    field_1: 2,
    field_2: entries.length,
    field_3: entries.length,
    field_7: { field_1: 2, field_2: 0 },
  });
  const decode = (packed) => {
    const read = flatParquetColumnDecoder(
      { type: 'INT32', codec: 'UNCOMPRESSED' },
      { name: 'id', type: 'INT32', repetition_type: 'REQUIRED' },
      {},
    );
    const page = parquetV1Page(Buffer.of(2, 3, packed, 0), 4, 8);
    return read(Buffer.concat([header, entries, page.bytes]), 0, 0, 4, true, 1);
  };
  const [chunk] = decode(0x04);
  assert.equal(chunk.rowEnd, 1);
  assert.deepEqual(chunk.columnData, Int32Array.of(21));
  assert.throws(() => decode(0x84), /Invalid Parquet dictionary index/);
});

test('preserves JSON and BSON across Parquet annotations', async () => {
  const json = ' { "name": "雪" } ';
  const bson = Buffer.of(5, 0, 0, 0, 0);
  for (const { type, value, expected, converted, logical } of [
    {
      type: 'string', value: Buffer.from(json), expected: json,
      converted: 19, logical: 12,
    },
    {
      type: 'binary', value: bson, expected: new Uint8Array(bson),
      converted: 20, logical: 13,
    },
  ]) {
    const schema = {
      type: 'struct',
      'schema-id': 0,
      fields: [{ id: 1, name: 'payload', type, required: true }],
    };
    const payload = Buffer.alloc(4 + value.length);
    payload.writeUInt32LE(value.length);
    value.copy(payload, 4);
    const dictionaryHeader = compactStruct({
      field_1: 2,
      field_2: payload.length,
      field_3: payload.length,
      field_7: { field_1: 1, field_2: 0 },
    });
    const dictionary = Buffer.concat([dictionaryHeader, payload]);
    const encoded = parquetV1Page(Buffer.of(1, 2, 0), 1, 8);
    for (const annotations of [
      { field_6: converted },
      { field_10: { [`field_${logical}`]: {} } },
      { field_6: converted, field_10: { [`field_${logical}`]: {} } },
    ]) {
      for (const column of [
        { pages: [parquetV1Page(payload, 1)] },
        { pages: [encoded], dictionary },
      ]) {
        const bytes = parquetFixture(
          [{
            field_1: 6, field_3: 0, field_4: 'payload', field_9: 1,
            ...annotations,
          }],
          [{ path: ['payload'], type: 6, ...column }],
          1,
        );
        assert.deepEqual(
          await decodeParquet(bytes, schema), [{ payload: expected }],
        );
      }
    }
  }
});

test('preserves decoded Parquet Unicode and rejects malformed UTF-8', async (
  ) => {
  const definition = {
    type: 'struct',
    'schema-id': 0,
    fields: [{ id: 1, name: 'text', type: 'string', required: false }],
  };
  const rows = [
    '',
    '\ufeffBOM',
    'emoji \u{1f9ca}',
    'embedded\u0000NUL',
    '\ue000\u{10000}',
    null,
  ].map((text) => ({ text }));
  for (const version of ['v1', 'v2']) {
    const bytes = encodeParquet(definition, rows, {
      'write.parquet.page-version': version,
    });
    assert.deepEqual(await decodeParquet(bytes, definition), rows);
    const required = {
      ...definition,
      fields: [{ ...definition.fields[0], required: true }],
    };
    await assert.rejects(
      decodeParquet(bytes, required),
      /Missing required field text/,
    );
  }

  const payload = Buffer.of(2, 0, 0, 0, 2, 1, 3, 0, 0, 0, 0xed, 0xa0, 0x80);
  for (const [annotation, code] of [
    [{}, 'INVALID_ARGUMENT'],
    [{ field_6: 0, field_10: { field_1: {} } }, 'CORRUPT_DATA'],
  ]) {
    const bytes = parquetFixture(
      [{ field_1: 6, field_3: 1, field_4: 'text', field_9: 1, ...annotation }],
      [{ path: ['text'], type: 6, pages: [parquetV1Page(payload, 1)] }],
      1,
    );
    await assert.rejects(decodeParquet(bytes, definition), {
      icebergCode: code,
    });
  }
});

test(
  'packs Parquet text dictionaries and validates each entry independently',
  () => {
    const definition = {
      type: 'struct',
      'schema-id': 0,
      fields: [{ id: 1, name: 'text', type: 'string', required: false }],
    };
    const labels = ['', '\ufeffBOM', 'emoji \u{1f9ca}', 'a\0b', null];
    const rows = Array.from({ length: 4096 }, (_, row) => ({
      text: labels[row % labels.length],
    }));
    const bytes = encodeParquet(definition, rows, {
      'write.parquet.compression-codec': 'uncompressed',
    });
    const metadata = parquetMetadata(bytes);
    const column = metadata.row_groups[0].columns[0].meta_data;
    const element = metadata.schema[1];
    assert.ok(column.dictionary_page_offset);
    const start = Number(column.dictionary_page_offset);
    const chunk = Uint8Array.from(
      bytes.subarray(start, start + Number(column.total_compressed_size)),
    );
    const pages = flatParquetColumnDecoder(column, element, {}, 'all')(
      chunk.buffer,
      start,
      0,
      rows.length,
    );
    assert.ok(pages.every((page) => page.packedUtf8));
    assert.deepEqual(
      pages.flatMap((page) => page.columnData),
      rows.map((row) => row.text),
    );

    const malformed = Uint8Array.of(1, 0, 0, 0, 0xc2, 1, 0, 0, 0, 0xa2);
    const header = compactStruct({
      field_1: 2,
      field_2: malformed.length,
      field_3: malformed.length,
      field_7: { field_1: 2, field_2: 0 },
    });
    const badPage = Uint8Array.from(Buffer.concat([header, malformed]));
    assert.throws(
      () =>
        flatParquetColumnDecoder(column, element, {}, 'all')(
          badPage.buffer,
          0,
          0,
          0,
        ),
      { name: 'TypeError', message: /not valid/i },
    );
  },
);

test(
  'v2 Parquet chooses delta page by page and preserves explicit encodings and statistics',
  async () => {
    const definition = {
      type: 'struct',
      'schema-id': 0,
      fields: [
        { id: 1, name: 'id', type: 'int', required: true },
        { id: 2, name: 'text', type: 'string', required: false },
      ],
    };
    let random = 0x31b74af;
    const next = () => {
      random ^= random << 13;
      random ^= random >>> 17;
      random ^= random << 5;
      return random;
    };
    const rows = Array.from({ length: 256 }, (_, index) => {
      const sorted = index < 128;
      const id = sorted ? index - 64 : next();
      return {
        id,
        text: (() => {
          if (index % 13 === 0) {
            return null;
          }
          if (sorted) {
            return (
              'common-prefix-with-a-nul\0' + String(index).padStart(4, '0')
            );
          }
          return (
            (next() >>> 0).toString(16).padStart(8, '0') +
            (next() >>> 0).toString(16).padStart(8, '0')
          );
        })(),
      };
    });
    const settings = {
      'write.parquet.page-version': 'v2',
      'write.parquet.page-row-limit': '128',
    };
    const bytes = encodeParquet(definition, rows, settings);
    const columns = parquetMetadata(bytes).row_groups[0].columns.map(
      (column) => column.meta_data,
    );
    assert.deepEqual(
      columns.map((column) => column.encodings),
      [
        ['DELTA_BINARY_PACKED', 'PLAIN'],
        ['DELTA_BYTE_ARRAY', 'PLAIN'],
      ],
    );
    assert.deepEqual(
      columns.map((column) =>
        column.encoding_stats.map((entry) => entry.count),
      ),
      [
        [1, 1],
        [1, 1],
      ],
    );
    assert.equal(columns[1].statistics.null_count, 20n);
    assert.deepEqual(await decodeParquet(bytes, definition), rows);

    for (const options of [
      { 'write.parquet.page-version': 'v1' },
      {
        'write.parquet.encoding.column.id': 'plain',
        'write.parquet.encoding.column.text': 'plain',
      },
    ]) {
      const file = encodeParquet(definition, rows, { ...settings, ...options });
      const [{ columns }] = parquetMetadata(file).row_groups;
      for (const { meta_data: columnMetadata } of columns) {
        assert.ok(
          columnMetadata.encoding_stats.every(
            (entry) => entry.encoding === 'PLAIN',
          ),
        );
      }
      assert.deepEqual(await decodeParquet(file, definition), rows);
    }
  },
);

test(
  'fixed-width page starts and ASCII byte lengths follow the Parquet page layout',
  async () => {
    const definition = {
      type: 'struct',
      'schema-id': 0,
      fields: [
        { id: 1, name: 'id', type: 'int', required: true },
        { id: 2, name: 'text', type: 'string', required: false },
      ],
    };
    const rows = [
      '',
      'n\0ul',
      null,
      'a'.repeat(201),
      '\u007f',
      'tiny',
      null,
    ].map((text, id) => ({ id, text }));
    for (const version of ['v1', 'v2']) {
      const bytes = encodeParquet(definition, rows, {
        'parquet.enable.dictionary': 'false',
        'write.parquet.page-version': version,
        'write.parquet.page-size-bytes': '12',
      });
      const [id] = parquetMetadata(bytes).row_groups[0].columns;
      const view = new DataView(
        bytes.buffer,
        bytes.byteOffset + Number(id.offset_index_offset),
        id.offset_index_length,
      );
      const starts = readOffsetIndex({ view, offset: 0 }).page_locations.map(
        (page) => Number(page.first_row_index),
      );
      assert.deepEqual(starts, [0, 2, 4, 6]);
      assert.deepEqual(await decodeParquet(bytes, definition), rows);
    }
  },
);
