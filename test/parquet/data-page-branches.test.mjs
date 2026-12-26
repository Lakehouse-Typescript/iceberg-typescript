import assert from 'node:assert/strict';
import test from 'node:test';
import { writeDeltaBytes, writeDeltaInt32 } from '../../dist/parquet/delta.js';
import {
  parquetEncodingId as encodings,
  parquetPageTypeId,
} from '../../dist/parquet/format.js';
import { dataPage } from '../../dist/parquet/read/pages/data-page.js';
import { parquetUtf8Value } from
  '../../dist/parquet/read/values/index.js';
import { packUtf8, unpackUtf8 } from '../../dist/rows/packed-utf8.js';
import { ByteWriter } from '../../dist/parquet/write/pages/byte-writer.js';
import { writeRleBitPackedHybrid } from '../../dist/parquet/hybrid-encoding.js';

function decoder(type, options = {}) {
  return {
    column: { type, codec: 'UNCOMPRESSED' },
    element: { type_length: options.typeLength },
    compressors: {},
    levels: options.levels ?? { definition: 0, repetition: 0 },
    convert: options.convert,
    packedText: { plain: options.packed ?? false },
    expandDictionaryNulls: false,
    maxValues: options.maxValues ?? 10_000,
  };
}

function v1(type, count, encoding, body, dictionary, options = {}) {
  const bytes = Uint8Array.from(body);
  return dataPage(
    {
      field_1: parquetPageTypeId.DATA_PAGE,
      field_5: { field_1: count, field_2: encoding },
    },
    bytes,
    bytes.length,
    count,
    dictionary,
    decoder(type, options),
  );
}

function joinBytes(...chunks) {
  const size = chunks.reduce((total, bytes) => total + bytes.length, 0);
  const result = new Uint8Array(size);
  let offset = 0;
  for (const bytes of chunks) {
    result.set(bytes, offset);
    offset += bytes.length;
  }
  return result;
}

function v2({
  type = 'INT32',
  count = 1,
  numNulls = 0,
  numRows = count,
  encoding = encodings.PLAIN,
  repetitions = new Uint8Array(),
  definitions = new Uint8Array(),
  payload = new Uint8Array(4),
  dictionary,
  levels = { definition: 0, repetition: 0 },
  options = {},
}) {
  const body = joinBytes(repetitions, definitions, payload);
  return dataPage(
    {
      field_1: parquetPageTypeId.DATA_PAGE_V2,
      field_8: {
        field_1: count,
        field_2: numNulls,
        field_3: numRows,
        field_4: encoding,
        field_5: definitions.length,
        field_6: repetitions.length,
        field_7: false,
      },
    },
    body,
    body.length,
    count,
    dictionary,
    decoder(type, { ...options, levels }),
  );
}

test('covers empty Parquet data-page encodings', () => {
  const cases = [
    ['DOUBLE', encodings.ALP],
    ['BOOLEAN', encodings.RLE],
    ['INT32', encodings.DELTA_BINARY_PACKED],
    ['BYTE_ARRAY', encodings.DELTA_LENGTH_BYTE_ARRAY],
    ['BYTE_ARRAY', encodings.DELTA_BYTE_ARRAY],
    ['INT32', encodings.BYTE_STREAM_SPLIT],
    ['INT32', encodings.RLE_DICTIONARY],
  ];
  for (const [type, encoding] of cases) {
    assert.deepEqual(
      v1(type, 0, encoding, new Uint8Array()).values,
      [],
    );
  }
});

test('decodes nonempty Boolean RLE values', () => {
  assert.deepEqual(
    v1('BOOLEAN', 1, encodings.RLE, [2, 0, 0, 0, 2, 1]).values,
    [true],
  );
});

test('validates byte-stream split lengths and delta physical types', () => {
  assert.throws(
    () => v1('INT32', 1, encodings.BYTE_STREAM_SPLIT, []),
    { icebergCode: 'CORRUPT_DATA' },
  );
  assert.throws(
    () => v1('INT32', 2, encodings.BYTE_STREAM_SPLIT, [1]),
    { icebergCode: 'CORRUPT_DATA' },
  );
  assert.deepEqual(
    v1('INT32', 1, encodings.BYTE_STREAM_SPLIT, [42, 0, 0, 0]).values,
    Int32Array.of(42),
  );
  assert.throws(
    () => v1('INT32', 1, encodings.DELTA_LENGTH_BYTE_ARRAY, [0]),
    { icebergCode: 'CORRUPT_DATA' },
  );

  const writer = new ByteWriter();
  writeDeltaBytes(writer, [Uint8Array.of(1)], true);
  assert.throws(
    () => v1(
      'FIXED_LEN_BYTE_ARRAY', 1, encodings.DELTA_BYTE_ARRAY,
      writer.getBytes(), undefined, { typeLength: 2 },
    ),
    { icebergCode: 'CORRUPT_DATA' },
  );
});

test('decodes dictionary values and preserves missing-dictionary errors', () => {
  assert.deepEqual(
    v1(
      'INT32', 1, encodings.RLE_DICTIONARY, [0],
      { values: Int32Array.of(42) },
    ).values,
    Int32Array.of(42),
  );
  assert.throws(
    () => v1('INT32', 1, encodings.RLE_DICTIONARY, [0]),
    { icebergCode: 'CORRUPT_DATA', message: 'Missing Parquet dictionary' },
  );
});

test('rejects unsupported and trailing Parquet page values', () => {
  assert.throws(
    () => v1('INT32', 1, 99, [0, 0, 0, 0]),
    { icebergCode: 'UNSUPPORTED_FEATURE' },
  );

  const delta = new ByteWriter();
  writeDeltaInt32(delta, Int32Array.of(42));
  assert.throws(
    () => v1(
      'INT32', 1, encodings.DELTA_BINARY_PACKED,
      joinBytes(delta.getBytes(), Uint8Array.of(0)),
    ),
    { icebergCode: 'CORRUPT_DATA' },
  );

  const deltaText = new ByteWriter();
  writeDeltaBytes(deltaText, [Uint8Array.of(65)], false);
  assert.throws(
    () => v1(
      'BYTE_ARRAY', 1, encodings.DELTA_LENGTH_BYTE_ARRAY,
      joinBytes(deltaText.getBytes(), Uint8Array.of(0)), undefined,
      { convert: parquetUtf8Value },
    ),
    { icebergCode: 'CORRUPT_DATA' },
  );
});

test('checks V2 row and null counts and accepts the -1 null-count sentinel', () => {
  assert.throws(
    () => v2({ numRows: 0 }),
    { icebergCode: 'CORRUPT_DATA' },
  );
  assert.throws(
    () => v2({
      numRows: 0,
      repetitions: Uint8Array.of(2, 1),
      levels: { definition: 0, repetition: 1 },
      payload: new Uint8Array(),
    }),
    { icebergCode: 'CORRUPT_DATA' },
  );
  assert.throws(
    () => v2({
      numNulls: 1,
      definitions: Uint8Array.of(2, 1),
      levels: { definition: 1, repetition: 0 },
    }),
    { icebergCode: 'CORRUPT_DATA' },
  );
  assert.deepEqual(
    v2({
      numNulls: -1,
      definitions: Uint8Array.of(2, 1),
      levels: { definition: 1, repetition: 0 },
      payload: Uint8Array.of(42, 0, 0, 0),
    }).values,
    Int32Array.of(42),
  );
});

test('packs both delta encodings across nulls and partial UTF-8 prefixes', () => {
  const values = [
    null, 'é', null, 'ê', 'ê', '', '\ufeffBOM', 'a\0b', null,
    '🧊', '🧋', 'x'.repeat(65), 'x'.repeat(64), null,
  ];
  const levels = new ByteWriter();
  writeRleBitPackedHybrid(
    levels, Uint8Array.from(values, (v) => v === null ? 0 : 1), 1,
  );
  const present = values.filter((v) => v !== null).map((v) => Buffer.from(v));
  for (const encoding of [
    encodings.DELTA_BYTE_ARRAY, encodings.DELTA_LENGTH_BYTE_ARRAY,
  ]) {
    const payload = new ByteWriter();
    writeDeltaBytes(payload, present, encoding === encodings.DELTA_BYTE_ARRAY);
    const page = v2({
      type: 'BYTE_ARRAY', count: values.length, encoding,
      numNulls: values.length - present.length,
      levels: { definition: 1, repetition: 0 },
      definitions: levels.getBytes(), payload: payload.getBytes(),
      options: { convert: parquetUtf8Value, packed: true },
    });
    assert.deepEqual(page.values, []);
    assert.deepEqual(unpackUtf8(page.packedUtf8), values);
    assert.equal(page.packedUtf8.nullCount, 4);
  }
});

test('packed delta text validates each string, prefixes and trailing bytes', () => {
  const options = { convert: parquetUtf8Value, packed: true };
  const corrupt = { icebergCode: 'CORRUPT_DATA' };
  for (const encoding of [
    encodings.DELTA_BYTE_ARRAY, encodings.DELTA_LENGTH_BYTE_ARRAY,
  ]) {
    const decode = (payload) =>
      v1('BYTE_ARRAY', 2, encoding, payload, undefined, options);
    const bytes = new ByteWriter();
    // Together these bytes form a valid character, individually they do not.
    writeDeltaBytes(bytes, [Buffer.of(0xc2), Buffer.of(0xa2)],
      encoding === encodings.DELTA_BYTE_ARRAY);
    assert.throws(() => decode(bytes.getBytes()), corrupt);
    const text = new ByteWriter();
    writeDeltaBytes(text, [Buffer.from('abc'), Buffer.from('abcd')],
      encoding === encodings.DELTA_BYTE_ARRAY);
    const payload = text.getBytes();
    assert.throws(() => decode(payload.subarray(0, -1)), corrupt);
    assert.throws(() => decode(joinBytes(payload, Buffer.of(0))), corrupt);
    assert.deepEqual(unpackUtf8(decode(payload).packedUtf8), ['abc', 'abcd']);
  }
  const invalid = new ByteWriter();
  writeDeltaInt32(invalid, Int32Array.of(0, 2));
  writeDeltaInt32(invalid, Int32Array.of(1, 0));
  invalid.appendBytes(Buffer.of(65));
  assert.throws(() => v1('BYTE_ARRAY', 2, encodings.DELTA_BYTE_ARRAY,
    invalid.getBytes(), undefined, options), corrupt);
});

test('falls back when decoded delta text plus offsets exceeds the page budget', () => {
  const count = 128;
  const size = 65536;
  const payload = new ByteWriter();
  const prefixes = new Int32Array(count).fill(size, 1);
  const lengths = new Int32Array(count);
  lengths[0] = size;
  writeDeltaInt32(payload, prefixes);
  writeDeltaInt32(payload, lengths);
  payload.appendBytes(Buffer.alloc(size, 65));
  const page = v1('BYTE_ARRAY', count, encodings.DELTA_BYTE_ARRAY,
    payload.getBytes(), undefined, { convert: parquetUtf8Value, packed: true });
  assert.equal(page.packedUtf8, undefined);
  assert.deepEqual(page.values, new Array(count).fill('A'.repeat(size)));
});

test('packs plain and repeated dictionary text pages', () => {
  const dictionary = { packed: packUtf8(['value'], 'Parquet') };
  const flat = v2({
    encoding: encodings.RLE_DICTIONARY,
    payload: Uint8Array.of(0),
    dictionary,
  });
  assert.deepEqual(flat.values, []);
  assert.equal(flat.packedUtf8.length, 1);

  const repeated = v2({
    encoding: encodings.RLE_DICTIONARY,
    repetitions: Uint8Array.of(2, 0),
    payload: Uint8Array.of(0),
    dictionary,
    levels: { definition: 0, repetition: 1 },
  });
  assert.deepEqual(repeated.values, []);
  assert.equal(repeated.packedUtf8.length, 1);
});

test('expands a dictionary page when null offsets exceed the packed budget', () => {
  const count = 2 * 1024 * 1024 + 1;
  const definitions = new ByteWriter();
  writeRleBitPackedHybrid(definitions, new Uint8Array(count), 1);
  const dictionary = { packed: packUtf8(['value'], 'Parquet') };
  const page = v2({
    count,
    numNulls: count,
    numRows: count,
    encoding: encodings.RLE_DICTIONARY,
    definitions: definitions.getBytes(),
    payload: new Uint8Array(),
    dictionary,
    levels: { definition: 1, repetition: 0 },
    options: { maxValues: count },
  });

  assert.deepEqual(page.values, []);
  assert.deepEqual(dictionary.values, ['value']);
});
