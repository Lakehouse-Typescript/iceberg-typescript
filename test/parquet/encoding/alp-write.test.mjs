import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  decodeParquet,
  encodeParquet,
} from '../../../dist/entrypoints/parquet.js';
import { parquetMetadata } from '../parquet-fixtures.mjs';
import { readParquetAlp } from '../../../dist/parquet/read/encoding/alp.js';
import { encodeParquetAlp } from '../../../dist/parquet/write/encoding/alp.js';

function bits(values, width) {
  const view = new DataView(
    values.buffer,
    values.byteOffset,
    values.byteLength,
  );
  return Array.from(
    { length: values.length },
    (_, index) => width === 4
      ? view.getUint32(index * width, true)
      : view.getBigUint64(index * width, true),
  );
}

function sampleValue(index, divisor, negativeInfinity) {
  if (index === 1) {
    return null;
  }
  if (index === 2) {
    return -0;
  }
  if (index === 3) {
    return NaN;
  }
  if (index === 4) {
    return negativeInfinity ? -Infinity : Infinity;
  }
  return (index % divisor) / (divisor === 97 ? 8 : 10);
}

function referenceAlp(bytes, count, type) {
  const float = type === 'FLOAT';
  const stride = float ? 4 : 8;
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  const vectorSize = 1 << view.getUint8(2);
  const vectorCount = Math.ceil(count / vectorSize);
  const output = float ? new Float32Array(count) : new Float64Array(count);
  const outputView = new DataView(output.buffer);
  const positive = [
    1, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9,
    1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18,
  ];
  const negative = [
    1, 1e-1, 1e-2, 1e-3, 1e-4, 1e-5, 1e-6, 1e-7, 1e-8, 1e-9,
    1e-10, 1e-11, 1e-12, 1e-13, 1e-14, 1e-15, 1e-16, 1e-17, 1e-18,
  ];
  let first = 0;

  for (let vector = 0; vector < vectorCount; vector++) {
    const offset = 7 + view.getUint32(7 + vector * 4, true);
    const exponent = view.getUint8(offset);
    const factor = view.getUint8(offset + 1);
    const exceptionCount = view.getUint16(offset + 2, true);
    const frame = float
      ? BigInt(view.getInt32(offset + 4, true))
      : view.getBigInt64(offset + 4, true);
    const width = view.getUint8(offset + 4 + stride);
    const size = Math.min(vectorSize, count - first);
    const packedStart = offset + stride + 5;
    const positions = packedStart + Math.ceil(size * width / 8);
    const exceptionValues = positions + exceptionCount * 2;

    for (let index = 0; index < size; index++) {
      let delta = 0n;
      for (let bit = 0; bit < width; bit++) {
        const bitIndex = index * width + bit;
        if (
          view.getUint8(packedStart + Math.floor(bitIndex / 8)) &
          (1 << (bitIndex % 8))
        ) {
          delta |= 1n << BigInt(bit);
        }
      }
      const integer = BigInt.asIntN(stride * 8, frame + delta);
      const decoded = float
        ? Math.fround(
            Math.fround(
              Math.fround(Number(integer)) * Math.fround(positive[factor]),
            ) * Math.fround(negative[exponent]),
          )
        : Number(integer) * positive[factor] * negative[exponent];
      output[first + index] = decoded;
    }

    for (let index = 0; index < exceptionCount; index++) {
      const position = view.getUint16(positions + index * 2, true);
      const source = exceptionValues + index * stride;
      const target = (first + position) * stride;
      if (float) {
        outputView.setUint32(target, view.getUint32(source, true), true);
      } else {
        outputView.setBigUint64(target, view.getBigUint64(source, true), true);
      }
    }
    first += size;
  }
  return output;
}

test('ALP preserves float bits across vectors and exact-value exceptions', () => {
  const bytes = Buffer.alloc(1_029 * 4);
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  for (let index = 0; index < 1_029; index++) {
    view.setFloat32(index * 4, Math.fround((index % 97) / 8), true);
  }
  view.setUint32(2 * 4, 0x8000_0000, true);
  view.setUint32(3 * 4, 0x7fc0_0055, true);
  view.setUint32(4 * 4, 0x7f80_0000, true);
  view.setUint32(5 * 4, 0xff80_0000, true);
  const input = new Float32Array(bytes.buffer, bytes.byteOffset, 1_029);
  const encoded = encodeParquetAlp(input, 'FLOAT', 1_000_000, 'float');
  const decoded = readParquetAlp(encoded, input.length, 'FLOAT');

  assert.equal(encoded[2], 10);
  const header = new DataView(encoded.buffer, encoded.byteOffset);
  assert.equal(header.getInt32(3, true), input.length);
  assert.deepEqual(bits(decoded, 4), bits(input, 4));
});

test('ALP preserves double bits, signed zero, NaN payloads and a partial vector', () => {
  const bytes = Buffer.alloc(1_025 * 8);
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  for (let index = 0; index < 1_025; index++) {
    view.setFloat64(index * 8, (index % 101) / 10, true);
  }
  view.setBigUint64(2 * 8, 0x8000_0000_0000_0000n, true);
  view.setBigUint64(3 * 8, 0x7ff8_0000_0000_0055n, true);
  view.setFloat64(4 * 8, Infinity, true);
  view.setFloat64(5 * 8, -Infinity, true);
  view.setFloat64(6 * 8, 1e100, true);
  const input = new Float64Array(bytes.buffer, bytes.byteOffset, 1_025);
  const encoded = encodeParquetAlp(input, 'DOUBLE', 1_000_000, 'double');
  const decoded = readParquetAlp(encoded, input.length, 'DOUBLE');

  assert.deepEqual(bits(decoded, 8), bits(input, 8));
});

test('reads a spec-format ALP vector fixture with a NaN payload exception', () => {
  const fixture = Buffer.from(
    '00000a040000000400000004030100070d0000000000000f' +
      '91adc856281500000100550000000000f87f',
    'hex',
  );
  const expected = Float64Array.of(1_500, 0, 2_500, 333.5);
  new DataView(expected.buffer).setBigUint64(
    8,
    0x7ff8_0000_0000_0055n,
    true,
  );

  assert.deepEqual(
    bits(readParquetAlp(fixture, expected.length, 'DOUBLE'), 8),
    bits(expected, 8),
  );
});

test('ALP writer output decodes with an independent page-layout reader', () => {
  const bytes = Buffer.alloc(1_025 * 8);
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  for (let index = 0; index < 1_025; index++) {
    view.setFloat64(index * 8, (index % 101) / 10, true);
  }
  view.setBigUint64(2 * 8, 0x8000_0000_0000_0000n, true);
  view.setBigUint64(3 * 8, 0x7ff8_0000_0000_0055n, true);
  view.setFloat64(4 * 8, Infinity, true);
  view.setFloat64(5 * 8, -Infinity, true);
  const input = new Float64Array(bytes.buffer, bytes.byteOffset, 1_025);
  const encoded = encodeParquetAlp(input, 'DOUBLE', 1_000_000, 'double');

  assert.deepEqual(bits(referenceAlp(encoded, input.length, 'DOUBLE'), 8),
    bits(input, 8));
});

test('ALP packs the full int32 and int64 delta widths', () => {
  const floats = Float32Array.of(-2_147_483_648, 1_073_741_824);
  const floatPage = encodeParquetAlp(floats, 'FLOAT', 1_000_000, 'float');
  assert.equal(floatPage[19], 32);
  assert.deepEqual(
    bits(readParquetAlp(floatPage, floats.length, 'FLOAT'), 4),
    bits(floats, 4),
  );

  const doubles = Float64Array.of(-(2 ** 63), 2 ** 62);
  const doublePage = encodeParquetAlp(
    doubles, 'DOUBLE', 1_000_000, 'double',
  );
  assert.equal(doublePage[23], 64);
  assert.deepEqual(
    bits(readParquetAlp(doublePage, doubles.length, 'DOUBLE'), 8),
    bits(doubles, 8),
  );
});

test('writes opt-in ALP pages with nulls and both Parquet page versions', async () => {
  const shape = {
    type: 'struct',
    'schema-id': 0,
    fields: [
      { id: 1, name: 'float', type: 'float', required: false },
      { id: 2, name: 'double', type: 'double', required: false },
    ],
  };
  const rows = Array.from({ length: 1_029 }, (_, index) => ({
    float: sampleValue(index, 97, false),
    double: sampleValue(index, 101, true),
  }));
  const expected = rows.map((row) => ({
    float: row.float === null ? null : Math.fround(row.float),
    double: row.double,
  }));

  for (const version of ['v1', 'v2']) {
    const file = encodeParquet(shape, rows, {
      'write.parquet.compression-codec': 'uncompressed',
      'write.parquet.page-version': version,
      'write.parquet.page-row-limit': '2048',
      'parquet.enable.bytestreamsplit': 'true',
      'write.parquet.encoding.column.float': 'alp',
      'write.parquet.encoding.column.double': 'ALP',
    });
    const columns = parquetMetadata(file).row_groups[0].columns;
    assert.deepEqual(
      columns.map(({ meta_data: columnMetadata }) =>
        columnMetadata.encoding_stats.at(-1).encoding),
      ['ALP', 'ALP'],
    );
    assert.ok(columns.every(({ meta_data: columnMetadata }) =>
      !columnMetadata.encodings.includes('RLE_DICTIONARY')));
    assert.deepEqual(await decodeParquet(file, shape), expected);
  }
});

test('keeps ALP opt-in and rejects it for non-floating-point columns', () => {
  const shape = {
    type: 'struct',
    'schema-id': 0,
    fields: [{ id: 1, name: 'value', type: 'int', required: true }],
  };
  const plain = encodeParquet(shape, [{ value: 7 }], {
    'write.parquet.compression-codec': 'uncompressed',
  });
  assert.ok(
    !parquetMetadata(plain).row_groups[0].columns[0].meta_data.encodings
      .includes('ALP'),
  );
  assert.throws(
    () => encodeParquet(shape, [{ value: 7 }], {
      'write.parquet.encoding.column.value': 'alp',
    }),
    /Invalid Parquet encoding/,
  );
});
