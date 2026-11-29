import { countByteBits } from '../rows/validity-bitmap.js';
import { IcebergError } from '../errors.js';
const positionsPerContainer = 256;
const denseBytes = 32;
const maxContainers = 8192;
export const maxMumblingBitmapPositions = positionsPerContainer * maxContainers;
const limit = BigInt(maxMumblingBitmapPositions);
const headerSize = 6;

export interface MumblingBitmap {
  readonly cardinality: number;
  readonly lastPosition: bigint;
  has(position: bigint): boolean;
  positions(): IterableIterator<bigint, void, unknown>;
}

function packedValue(
  bytes: Uint8Array,
  start: number,
  width: number,
  index: number,
): number {
  if (width === 0) {
    return 0;
  }
  const bit = index * width;
  const offset = start + (bit >>> 3);
  const shift = 8 - (bit & 7) - width;
  const first = bytes[offset] ?? 0;
  return (
    (shift >= 0
      ? first >>> shift
      : (first << -shift) | ((bytes[offset + 1] ?? 0) >>> (8 + shift))) &
    ((1 << width) - 1)
  );
}

function packValues(values: Uint8Array, width: number, shift: number): Buffer {
  const bytes = Buffer.alloc(Math.ceil((values.length * width) / 8));
  if (width === 0) {
    return bytes;
  }
  const mask = (1 << width) - 1;
  for (let index = 0; index < values.length; index++) {
    const value = ((values[index] ?? 0) >>> shift) & mask;
    const bit = index * width;
    const offset = bit >>> 3;
    const remaining = 8 - (bit & 7) - width;
    if (remaining >= 0) {
      bytes[offset] = (bytes[offset] ?? 0) | (value << remaining);
    } else {
      bytes[offset] = (bytes[offset] ?? 0) | (value >>> -remaining);
      bytes[offset + 1] = value << (8 + remaining);
    }
  }
  return bytes;
}

function encodeDescriptors(descriptors: Uint8Array, output: Buffer[]): void {
  for (let offset = 0; offset < descriptors.length; offset += 256) {
    const chunk = descriptors.slice(offset, offset + 256);
    const min = Math.min(...chunk);
    const histogram = new Uint16Array(9);
    let maxWidth = 0;
    for (let index = 0; index < chunk.length; index++) {
      const value = (chunk[index] ?? 0) - min;
      chunk[index] = value;
      const width = 32 - Math.clz32(value);
      histogram[width] = (histogram[width] ?? 0) + 1;
      maxWidth = Math.max(maxWidth, width);
    }
    let primaryWidth = maxWidth;
    let bestSize = Math.ceil((chunk.length * maxWidth) / 8);
    let exceptionCount = 0;
    for (let width = maxWidth - 1; width >= 0; width--) {
      exceptionCount += histogram[width + 1] ?? 0;
      const size =
        Math.ceil((chunk.length * width) / 8) +
        exceptionCount +
        Math.ceil((exceptionCount * (maxWidth - width)) / 8);
      if (exceptionCount <= 255 && size < bestSize) {
        bestSize = size;
        primaryWidth = width;
      }
    }
    const offsets: number[] = [];
    const values: number[] = [];
    for (let index = 0; index < chunk.length; index++) {
      if ((chunk[index] ?? 0) >>> primaryWidth) {
        offsets.push(index);
        values.push(chunk[index] ?? 0);
      }
    }
    const exceptionWidth = maxWidth - primaryWidth;
    output.push(
      Buffer.from([primaryWidth | (exceptionWidth << 4), offsets.length, min]),
      packValues(chunk, primaryWidth, 0),
      Buffer.from(offsets),
      packValues(Uint8Array.from(values), exceptionWidth, primaryWidth),
    );
  }
}

function decodeDescriptors(bytes: Uint8Array, descriptors: Uint8Array): number {
  let offset = headerSize;
  for (let start = 0; start < descriptors.length; start += 256) {
    const count = Math.min(256, descriptors.length - start);
    if (offset + 3 > bytes.length) {
      throw new IcebergError(
        'CORRUPT_DATA',
        'Truncated Mumbling descriptor header',
      );
    }
    const widths = bytes[offset++] ?? 0;
    const exceptionCount = bytes[offset++] ?? 0;
    const min = bytes[offset++] ?? 0;
    const primaryWidth = widths & 15;
    const exceptionWidth = widths >>> 4;
    if (
      primaryWidth + exceptionWidth > 8 ||
      (exceptionCount > 0 && exceptionWidth === 0) ||
      exceptionCount > count
    ) {
      throw new IcebergError(
        'CORRUPT_DATA',
        'Invalid Mumbling descriptor bit widths or exception count',
      );
    }
    const primary = offset;
    const offsets = primary + Math.ceil((count * primaryWidth) / 8);
    const exceptions = offsets + exceptionCount;
    offset = exceptions + Math.ceil((exceptionCount * exceptionWidth) / 8);
    if (offset > bytes.length) {
      throw new IcebergError('CORRUPT_DATA', 'Truncated Mumbling descriptors');
    }
    const high = new Uint8Array(count);
    for (let index = 0; index < exceptionCount; index++) {
      const target = bytes[offsets + index] ?? 0;
      const value = packedValue(bytes, exceptions, exceptionWidth, index);
      if (target >= count || high[target] || !value) {
        throw new IcebergError(
          'CORRUPT_DATA',
          'Invalid Mumbling descriptor exception',
        );
      }
      high[target] = value;
    }
    for (let index = 0; index < count; index++) {
      const value =
        min +
        (packedValue(bytes, primary, primaryWidth, index) |
          ((high[index] ?? 0) << primaryWidth));
      if (value >= 64) {
        throw new IcebergError(
          'UNSUPPORTED_FEATURE',
          'Unsupported Mumbling container type',
        );
      }
      descriptors[start + index] = value;
    }
  }
  return offset;
}

function denseContains(
  bytes: Uint8Array,
  start: number,
  position: number,
): boolean {
  return (
    ((bytes[start + (position >>> 3)] ?? 0) & (0x80 >>> (position & 7))) !== 0
  );
}

export function encodeMumblingBitmap(
  positions: Iterable<bigint, unknown, unknown>,
): Uint8Array {
  const dense = Buffer.alloc(maxContainers * denseBytes);
  const counts = new Uint16Array(maxContainers);
  let cardinality = 0;
  let containerCount = 0;
  for (const position of positions) {
    if (typeof position !== 'bigint' || position < 0n || position >= limit) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        'Invalid Mumbling bitmap position',
      );
    }
    const n = Number(position);
    const byte = n >>> 3;
    const mask = 0x80 >>> (n & 7);
    if ((dense[byte] ?? 0) & mask) {
      continue;
    }
    const container = n >>> 8;
    dense[byte] = (dense[byte] ?? 0) | mask;
    counts[container] = (counts[container] ?? 0) + 1;
    cardinality++;
    containerCount = Math.max(containerCount, container + 1);
  }
  const header = Buffer.alloc(headerSize);
  header[0] = 1;
  header.writeUIntLE(cardinality, 1, 3);
  header.writeUInt16LE(containerCount, 4);
  const descriptors = new Uint8Array(containerCount);
  const payload = Buffer.allocUnsafe(
    cardinality < containerCount * denseBytes
      ? cardinality
      : containerCount * denseBytes,
  );
  let offset = 0;
  for (let container = 0; container < containerCount; container++) {
    const count = counts[container] ?? 0;
    if (!count) {
      continue;
    }
    const start = container * denseBytes;
    if (count >= denseBytes) {
      descriptors[container] = 32;
      dense.copy(payload, offset, start, start + denseBytes);
      offset += denseBytes;
    } else {
      descriptors[container] = count;
      for (let position = 0; position < positionsPerContainer; position++) {
        if (denseContains(dense, start, position)) {
          payload[offset++] = position;
        }
      }
    }
  }
  const output = [header];
  encodeDescriptors(descriptors, output);
  output.push(payload.subarray(0, offset));
  return Buffer.concat(output);
}

export function decodeMumblingBitmap(input: Uint8Array): MumblingBitmap {
  if (input.length < headerSize || input[0] !== 1) {
    throw new IcebergError('CORRUPT_DATA', 'Invalid Mumbling bitmap header');
  }
  const bytes = Buffer.from(input);
  const count = bytes.readUInt16LE(4);
  const cardinality = bytes.readUIntLE(1, 3);
  if (count > maxContainers || cardinality > count * positionsPerContainer) {
    throw new IcebergError('CORRUPT_DATA', 'Invalid Mumbling bitmap size');
  }
  const descriptors = new Uint8Array(count);
  const offsets = new Uint32Array(count);
  let offset = decodeDescriptors(bytes, descriptors);
  let actual = 0;
  let lastContainer = -1;
  for (let container = 0; container < count; container++) {
    const descriptor = descriptors[container] ?? 0;
    const start = offset;
    offsets[container] = start;
    offset += Math.min(descriptor, denseBytes);
    if (offset > bytes.length) {
      throw new IcebergError(
        'CORRUPT_DATA',
        'Truncated Mumbling bitmap container',
      );
    }
    if (descriptor > 0) {
      lastContainer = container;
    }
    if (descriptor < 32) {
      for (let index = start + 1; index < offset; index++) {
        if ((bytes[index] ?? 0) <= (bytes[index - 1] ?? 0)) {
          throw new IcebergError(
            'CORRUPT_DATA',
            'Unordered Mumbling sparse container',
          );
        }
      }
      actual += descriptor;
    } else {
      let set = 0;
      for (let index = start; index < offset; index++) {
        set += countByteBits(bytes[index] ?? 0);
      }
      if (set < 32) {
        throw new IcebergError(
          'CORRUPT_DATA',
          'Invalid Mumbling dense container cardinality',
        );
      }
      actual += set;
    }
  }
  if (offset !== bytes.length || actual !== cardinality) {
    throw new IcebergError(
      'CORRUPT_DATA',
      'Inconsistent Mumbling bitmap length or cardinality',
    );
  }
  let lastPosition = -1n;
  if (lastContainer >= 0) {
    const descriptor = descriptors[lastContainer] ?? 0;
    const start = offsets[lastContainer] ?? 0;
    let last: number;
    if (descriptor >= denseBytes) {
      last = positionsPerContainer - 1;
      while (!denseContains(bytes, start, last)) {
        last--;
      }
    } else {
      last = bytes[start + descriptor - 1] ?? 0;
    }
    lastPosition = BigInt(lastContainer * positionsPerContainer + last);
  }
  return {
    cardinality,
    lastPosition,
    has(position) {
      if (position < 0n || position >= BigInt(count * positionsPerContainer)) {
        return false;
      }
      const n = Number(position);
      const container = n >>> 8;
      const descriptor = descriptors[container] ?? 0;
      const start = offsets[container] ?? 0;
      const value = n & 255;
      return descriptor >= 32
        ? denseContains(bytes, start, value)
        : bytes.subarray(start, start + descriptor).includes(value);
    },
    *positions(): IterableIterator<bigint, void, unknown> {
      for (let container = 0; container < count; container++) {
        const descriptor = descriptors[container] ?? 0;
        const start = offsets[container] ?? 0;
        const base = container * positionsPerContainer;
        if (descriptor < 32) {
          for (let index = 0; index < descriptor; index++) {
            yield BigInt(base + (bytes[start + index] ?? 0));
          }
        } else {
          for (let value = 0; value < positionsPerContainer; value++) {
            if (denseContains(bytes, start, value)) {
              yield BigInt(base + value);
            }
          }
        }
      }
    },
  };
}
