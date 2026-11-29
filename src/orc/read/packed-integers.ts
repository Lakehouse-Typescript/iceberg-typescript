import { IcebergError } from '../../errors.js';
import type { Bytes } from '../wire.js';

const widths = [
  ...Array.from({ length: 24 }, (_, i) => i + 1),
  26,
  28,
  30,
  32,
  40,
  48,
  56,
  64,
];

export function packedWidth(code: number): number {
  const width = widths[code];
  if (width === undefined) {
    throw new IcebergError('CORRUPT_DATA', 'Invalid ORC packed bit width');
  }
  return width;
}

export function packedWidthAtLeast(minimum: number): number | undefined {
  return widths.find((bits) => bits >= minimum);
}

export function unpackSmall<T>(
  source: Bytes,
  width: number,
  count: number,
  signed: boolean,
  convert: (value: number) => T,
): T[] {
  // At most seven bits from the next value remain buffered, so the accumulator
  // is exact.
  const values: T[] = new Array(count);
  const input = source.take(Math.ceil((width * count) / 8));
  let cursor = 0;
  let value = 0;
  let bits = 0;
  for (let i = 0; i < count; i++) {
    while (bits < width) {
      value = value * 256 + input.readUInt8(cursor++);
      bits += 8;
    }
    bits -= width;
    const divisor = 1 << bits;
    const raw = Math.floor(value / divisor);
    value -= raw * divisor;
    values[i] = convert(signed ? (raw >>> 1) ^ -(raw & 1) : raw);
  }
  return values;
}

export function unpack(source: Bytes, width: number, count: number): bigint[] {
  if (width <= 32) {
    return unpackSmall(source, width, count, false, BigInt);
  }
  const values: bigint[] = [];
  let value = 0n;
  let bits = 0;
  const mask = (1n << BigInt(width)) - 1n;
  for (let i = 0; i < count; i++) {
    while (bits < width) {
      value = (value << 8n) | BigInt(source.byte());
      bits += 8;
    }
    bits -= width;
    values.push((value >> BigInt(bits)) & mask);
    value &= (1n << BigInt(bits)) - 1n;
  }
  return values;
}
