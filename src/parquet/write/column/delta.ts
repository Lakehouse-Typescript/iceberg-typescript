import { IcebergError } from '../../../errors.js';
import {
  constantInt32Delta, writeConstantInt64Delta, writeDeltaInt32,
} from '../../delta.js';
import type { DecodedArray, Encoding, ParquetType } from '../../types.js';
import { ByteWriter } from '../byte-writer.js';
import { matchesOrderedLongs } from '../long-order.js';
import { encodePackedValues } from '../packed-page.js';
import type { PageSpan } from './pages.js';
import { deltaAsciiPage, type PlainUtf8 } from './variable-width.js';

export function orderedInt32Delta(values: DecodedArray): number | undefined {
  const length = values.length;
  if (length < 64 || length > 1_048_576) {
    return;
  }
  const packed = values instanceof Int32Array;
  if (packed ? !(values.buffer instanceof ArrayBuffer)
    : !Array.isArray(values)) {
    return;
  }
  const first = values[0];
  const second = values[1];
  const last = values[length - 1];
  if (
    typeof first !== 'number' || (first | 0) !== first ||
    typeof second !== 'number' || (second | 0) !== second ||
    typeof last !== 'number' || (last | 0) !== last
  ) {
    return;
  }
  const delta = second - first;
  // A nonzero stride without wraparound gives each row a distinct value.
  if (
    !delta || (delta | 0) !== delta || last - first !== (length - 1) * delta
  ) {
    return;
  }
  if (packed) {
    return constantInt32Delta(values, 0, length, first) === delta
      ? delta : undefined;
  }
  let expected = second;
  for (let index = 2; index < length - 1; index++) {
    expected += delta;
    if (values[index] !== expected) {
      return;
    }
  }
  return delta;
}

export function orderedInt64Delta(values: DecodedArray): bigint | undefined {
  if (values.length < 64 || values.length > 1_048_576) {
    return;
  }
  const first = values[0];
  const second = values[1];
  const last = values[values.length - 1];
  if (
    typeof first !== 'bigint' ||
    typeof second !== 'bigint' ||
    typeof last !== 'bigint'
  ) {
    return;
  }
  const delta = second - first;
  if (
    delta === 0n ||
    BigInt.asIntN(64, delta) !== delta ||
    last - first !== BigInt(values.length - 1) * delta
  ) {
    return;
  }
  // Verify the full run so its endpoints give exact signed bounds.
  return matchesOrderedLongs(values, second, delta) ? delta : undefined;
}

export function orderedInt64Page(
  values: DecodedArray,
  start: number,
  end: number,
  delta: bigint,
): { encoding: Encoding; bytes: Uint8Array; bounds: [bigint, bigint] }
  | undefined {
  const first = values[start];
  const last = values[end - 1];
  if (typeof first !== 'bigint' || typeof last !== 'bigint') {
    throw new IcebergError('INTERNAL_ERROR', 'Missing Parquet INT64 value');
  }
  const writer = new ByteWriter();
  writeConstantInt64Delta(writer, end - start, first, delta);
  const bytes = writer.getBytes();
  if (bytes.length >= 8 * (end - start)) {
    return;
  }
  return {
    encoding: 'DELTA_BINARY_PACKED',
    bytes,
    bounds: delta > 0n ? [first, last] : [last, first],
  };
}

function denseDeltaValues(
  values: DecodedArray, start: number, end: number,
): Int32Array {
  const dense = new Int32Array(end - start);
  let count = 0;
  for (let index = start; index < end; index++) {
    const value = values[index];
    if (value == null) {
      continue;
    }
    if (typeof value !== 'number' || value !== (value | 0)) {
      throw new IcebergError(
        'INVALID_ARGUMENT', `Expected a Parquet INT32 value, got ${value}`,
      );
    }
    dense[count++] = value;
  }
  return dense.subarray(0, count);
}

export function adaptiveDeltaPage(
  values: DecodedArray,
  type: ParquetType,
  utf8: PlainUtf8 | undefined,
  { start, end, byteSize, nullCount }: PageSpan,
  captureBounds: boolean,
  verifiedDelta?: number,
):
  | {
      encoding: Encoding;
      bytes: Uint8Array;
      bounds?: readonly [number, number] | undefined;
    }
  | undefined {
  if (type !== 'INT32' && !utf8?.ascii) {
    return;
  }
  const count = end - start - nullCount;
  if (count < 64) {
    return;
  }
  const sampleEnd = Math.min(end, start + 128);
  if (utf8?.ascii) {
    const strings = utf8.values
      .slice(start, sampleEnd)
      .filter((value) => value != null);
    if (strings.length < 32) {
      return;
    }
    const plainSize = strings.reduce(
      (size, value) => size + value.length + 4,
      0,
    );
    if (
      deltaAsciiPage(strings, 0, strings.length, strings.length).length * 4 >
      plainSize * 3
    ) {
      return;
    }
    const bytes = deltaAsciiPage(utf8.values, start, end, count);
    if (bytes.length * 4 <= (byteSize + 4 * count) * 3) {
      return { encoding: 'DELTA_BYTE_ARRAY', bytes };
    }
  } else {
    const encoding = 'DELTA_BINARY_PACKED';
    let bytes: Uint8Array;
    let bounds: readonly [number, number] | undefined;
    if (nullCount === 0) {
      if (verifiedDelta === undefined) {
        const sample = new ByteWriter();
        writeDeltaInt32(sample, values, start, sampleEnd);
        if (sample.position > 3 * (sampleEnd - start)) {
          return;
        }
      }
      const page = new ByteWriter();
      bounds = writeDeltaInt32(
        page,
        values,
        start,
        end,
        captureBounds,
        verifiedDelta,
      );
      bytes = page.getBytes();
    } else {
      const present = denseDeltaValues(values, start, sampleEnd);
      if (present.length < 32 ||
        encodePackedValues(present, type, undefined, encoding).length >
          3 * present.length) {
        return;
      }
      const input = denseDeltaValues(values, start, end);
      bytes = encodePackedValues(input, type, undefined, encoding);
    }
    if (bytes.length <= 3 * count) {
      return { encoding, bytes, bounds };
    }
  }
}
