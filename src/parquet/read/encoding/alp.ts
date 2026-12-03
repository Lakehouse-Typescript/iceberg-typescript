import { IcebergError } from '../../../errors.js';
import { littleEndian } from '../../format.js';
import type { ParquetType } from '../../types.js';
import { unpackParquetBits32 } from './packed.js';

const positivePowers = [
  1, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14,
  1e15, 1e16, 1e17, 1e18,
];
const negativePowers = [
  1, 1e-1, 1e-2, 1e-3, 1e-4, 1e-5, 1e-6, 1e-7, 1e-8, 1e-9, 1e-10, 1e-11, 1e-12,
  1e-13, 1e-14, 1e-15, 1e-16, 1e-17, 1e-18,
];

interface AlpVectorOutput {
  view: DataView;
  output: Float32Array | Float64Array;
  deltas: Uint32Array;
  float: boolean;
}

function decodeAlpVector(
  { view, output, deltas, float }: AlpVectorOutput,
  packed: Uint8Array,
  packedStart: number,
  first: number,
  size: number,
  width: number,
  frame: number | bigint,
  multiply: number,
  divide: number,
): void {
  if (width <= 32 && Number.isSafeInteger(Number(frame))) {
    unpackParquetBits32(packed, width, deltas, 0, size);
    const minimum = Number(frame);
    const decoded =
      size === deltas.length ? deltas : deltas.subarray(0, size);
    let index = first;
    if (float) {
      const scale = Math.fround(multiply);
      const inverse = Math.fround(divide);
      for (const delta of decoded) {
        const integer = (minimum + delta) | 0;
        output[index++] = Math.fround(Math.fround(integer) * scale) * inverse;
      }
    } else {
      for (const delta of decoded) {
        output[index++] = (minimum + delta) * multiply * divide;
      }
    }
  } else {
    const bitsPerValue = BigInt(width);
    const mask = (1n << bitsPerValue) - 1n;
    const minimum = BigInt(frame);
    let word = 0n;
    let bits = 0;
    let byte = 0;
    for (let i = 0; i < size; i++) {
      while (bits < width) {
        word |= BigInt(view.getUint8(packedStart + byte++)) << BigInt(bits);
        bits += 8;
      }
      const integer = BigInt.asIntN(64, minimum + (word & mask));
      output[first + i] = Number(integer) * multiply * divide;
      word >>= bitsPerValue;
      bits -= width;
    }
  }
}

function restoreAlpExceptions(
  view: DataView,
  outputBytes: DataView,
  positions: number,
  originals: number,
  exceptions: number,
  first: number,
  size: number,
  stride: number,
  float: boolean,
): void {
  for (let exception = 0; exception < exceptions; exception++) {
    const position = view.getUint16(positions + exception * 2, true);
    if (position >= size) {
      throw new IcebergError(
        'CORRUPT_DATA',
        'Invalid Parquet ALP exception position',
      );
    }
    const from = originals + exception * stride;
    const to = (first + position) * stride;
    if (float) {
      outputBytes.setUint32(to, view.getUint32(from, true), littleEndian);
    } else {
      outputBytes.setBigUint64(
        to,
        view.getBigUint64(from, true),
        littleEndian,
      );
    }
  }
}

function alpPageHeader(
  bytes: Uint8Array,
  count: number,
): { view: DataView; headerLength: number; vectorSize: number } {
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  const headerLength = 7;
  const logSize = bytes[2];
  if (
    bytes.length < headerLength ||
    bytes[0] ||
    bytes[1] ||
    logSize === undefined ||
    logSize < 3 ||
    logSize > 15 ||
    view.getInt32(3, true) !== count
  ) {
    throw new IcebergError('CORRUPT_DATA', 'Invalid Parquet ALP page header');
  }
  return { view, headerLength, vectorSize: 1 << logSize };
}

export function readParquetAlp(
  bytes: Uint8Array,
  count: number,
  type: ParquetType,
): Float32Array | Float64Array {
  if (type !== 'FLOAT' && type !== 'DOUBLE') {
    throw new IcebergError('CORRUPT_DATA', 'Invalid Parquet ALP physical type');
  }
  const float = type === 'FLOAT';
  const stride = float ? 4 : 8;
  const { view, headerLength, vectorSize } = alpPageHeader(bytes, count);
  const vectors = Math.ceil(count / vectorSize);
  let offset = headerLength + vectors * 4;
  if (offset + vectors * (stride + 5) > bytes.length) {
    throw new IcebergError('CORRUPT_DATA', 'Truncated Parquet ALP vectors');
  }

  const output = float ? new Float32Array(count) : new Float64Array(count);
  const outputBytes = new DataView(output.buffer);
  const deltas = new Uint32Array(Math.min(vectorSize, count));
  const vectorsOutput = { view, output, deltas, float };
  for (let vector = 0; vector < vectors; vector++) {
    if (
      view.getUint32(headerLength + vector * 4, true) !==
        offset - headerLength ||
      offset + stride + 5 > bytes.length
    ) {
      throw new IcebergError(
        'CORRUPT_DATA',
        'Invalid Parquet ALP vector offset',
      );
    }
    const first = vector * vectorSize;
    const size = Math.min(vectorSize, count - first);
    const exponent = view.getUint8(offset);
    const factor = view.getUint8(offset + 1);
    const exceptions = view.getUint16(offset + 2, true);
    const frame = float
      ? view.getInt32(offset + 4, true)
      : view.getBigInt64(offset + 4, true);
    const width = view.getUint8(offset + 4 + stride);
    if (
      exponent > (float ? 10 : 18) ||
      factor > exponent ||
      width > stride * 8 ||
      exceptions > size
    ) {
      throw new IcebergError(
        'CORRUPT_DATA',
        'Invalid Parquet ALP vector header',
      );
    }
    const packedStart = offset + stride + 5;
    const positions = packedStart + Math.ceil((size * width) / 8);
    const originals = positions + exceptions * 2;
    offset = originals + exceptions * stride;
    if (offset > bytes.length) {
      throw new IcebergError('CORRUPT_DATA', 'Truncated Parquet ALP vector');
    }
    const packed = bytes.subarray(packedStart, positions);
    const partial = (size * width) % 8;
    if (partial && view.getUint8(positions - 1) >>> partial) {
      throw new IcebergError('CORRUPT_DATA', 'Invalid Parquet ALP padding');
    }
    const multiply = positivePowers[factor];
    const divide = negativePowers[exponent];
    if (multiply === undefined || divide === undefined) {
      throw new IcebergError('CORRUPT_DATA', 'Invalid Parquet ALP scale');
    }
    decodeAlpVector(
      vectorsOutput,
      packed,
      packedStart,
      first,
      size,
      width,
      frame,
      multiply,
      divide,
    );
    restoreAlpExceptions(
      view, outputBytes, positions, originals, exceptions, first, size,
      stride, float,
    );
  }
  if (offset !== bytes.length) {
    throw new IcebergError(
      'CORRUPT_DATA',
      'Unexpected trailing Parquet ALP data',
    );
  }
  return output;
}
