import { countByteBits } from '../rows/validity-bitmap.js';
import { IcebergError } from '../errors.js';
const positionsPerContainer = 256;
const denseBytes = 32;
const maxContainers = 8192;
export const maxMumblingBitmapPositions = positionsPerContainer * maxContainers;
const limit = BigInt(maxMumblingBitmapPositions);
const headerSize = 6;

function byteView(bytes: ArrayBufferView): DataView {
  return new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
}

export interface MumblingBitmap {
  readonly cardinality: number;
  readonly lastPosition: bigint;
  has(position: bigint): boolean;
  positions(): IterableIterator<bigint, void, unknown>;
}

function packedValue(
  bytes: DataView,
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
  const first = bytes.getUint8(offset);
  return (
    (shift >= 0
      ? first >>> shift
      : (first << -shift) | (bytes.getUint8(offset + 1) >>> (8 + shift))) &
    ((1 << width) - 1)
  );
}

function packValues(values: Uint8Array, width: number, shift: number): Buffer {
  const bytes = Buffer.alloc(Math.ceil((values.length * width) / 8));
  if (width === 0) {
    return bytes;
  }
  const input = byteView(values);
  const output = byteView(bytes);
  const mask = (1 << width) - 1;
  for (let index = 0; index < values.length; index++) {
    const value = (input.getUint8(index) >>> shift) & mask;
    const bit = index * width;
    const offset = bit >>> 3;
    const remaining = 8 - (bit & 7) - width;
    if (remaining >= 0) {
      output.setUint8(offset, output.getUint8(offset) | (value << remaining));
    } else {
      output.setUint8(offset, output.getUint8(offset) | (value >>> -remaining));
      output.setUint8(offset + 1, value << (8 + remaining));
    }
  }
  return bytes;
}

function encodeDescriptors(descriptors: Uint8Array, output: Buffer[]): void {
  for (let offset = 0; offset < descriptors.length; offset += 256) {
    const chunk = descriptors.slice(offset, offset + 256);
    const chunkView = byteView(chunk);
    const min = Math.min(...chunk);
    const histogram = new Uint16Array(9);
    const histogramView = byteView(histogram);
    let maxWidth = 0;
    for (let index = 0; index < chunk.length; index++) {
      const value = chunkView.getUint8(index) - min;
      chunkView.setUint8(index, value);
      const width = 32 - Math.clz32(value);
      const histogramOffset = width * Uint16Array.BYTES_PER_ELEMENT;
      histogramView.setUint16(
        histogramOffset,
        histogramView.getUint16(histogramOffset, true) + 1,
        true,
      );
      maxWidth = Math.max(maxWidth, width);
    }
    let primaryWidth = maxWidth;
    let bestSize = Math.ceil((chunk.length * maxWidth) / 8);
    let exceptionCount = 0;
    for (let width = maxWidth - 1; width >= 0; width--) {
      const histogramOffset = (width + 1) * Uint16Array.BYTES_PER_ELEMENT;
      exceptionCount += histogramView.getUint16(histogramOffset, true);
      const size =
        Math.ceil((chunk.length * width) / 8) +
        exceptionCount +
        Math.ceil((exceptionCount * (maxWidth - width)) / 8);
      // The minimum is never an exception, so at most 255 entries qualify.
      if (size < bestSize) {
        bestSize = size;
        primaryWidth = width;
      }
    }
    const offsets: number[] = [];
    const values: number[] = [];
    for (let index = 0; index < chunk.length; index++) {
      const value = chunkView.getUint8(index);
      if (value >>> primaryWidth) {
        offsets.push(index);
        values.push(value);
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
  const bytesView = byteView(bytes);
  const descriptorsView = byteView(descriptors);
  let offset = headerSize;
  for (let start = 0; start < descriptors.length; start += 256) {
    const count = Math.min(256, descriptors.length - start);
    if (offset + 3 > bytes.length) {
      throw new IcebergError(
        'CORRUPT_DATA',
        'Truncated Mumbling descriptor header',
      );
    }
    const widths = bytesView.getUint8(offset++);
    const exceptionCount = bytesView.getUint8(offset++);
    const min = bytesView.getUint8(offset++);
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
    const highView = byteView(high);
    for (let index = 0; index < exceptionCount; index++) {
      const target = bytesView.getUint8(offsets + index);
      const value = packedValue(bytesView, exceptions, exceptionWidth, index);
      if (target >= count || highView.getUint8(target) || !value) {
        throw new IcebergError(
          'CORRUPT_DATA',
          'Invalid Mumbling descriptor exception',
        );
      }
      highView.setUint8(target, value);
    }
    for (let index = 0; index < count; index++) {
      const value =
        min +
        (packedValue(bytesView, primary, primaryWidth, index) |
          (highView.getUint8(index) << primaryWidth));
      if (value >= 64) {
        throw new IcebergError(
          'UNSUPPORTED_FEATURE',
          'Unsupported Mumbling container type',
        );
      }
      descriptorsView.setUint8(start + index, value);
    }
  }
  return offset;
}

function denseContains(
  bytes: DataView,
  start: number,
  position: number,
): boolean {
  return (
    (bytes.getUint8(start + (position >>> 3)) & (0x80 >>> (position & 7))) !==
    0
  );
}

export function encodeMumblingBitmap(
  positions: Iterable<bigint, unknown, unknown>,
): Uint8Array {
  const dense = Buffer.alloc(maxContainers * denseBytes);
  const denseView = byteView(dense);
  const counts = new Uint16Array(maxContainers);
  const countsView = byteView(counts);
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
    if (denseView.getUint8(byte) & mask) {
      continue;
    }
    const container = n >>> 8;
    denseView.setUint8(byte, denseView.getUint8(byte) | mask);
    const countOffset = container * Uint16Array.BYTES_PER_ELEMENT;
    countsView.setUint16(
      countOffset,
      countsView.getUint16(countOffset, true) + 1,
      true,
    );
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
    const countOffset = container * Uint16Array.BYTES_PER_ELEMENT;
    const count = countsView.getUint16(countOffset, true);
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
        if (denseContains(denseView, start, position)) {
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

function lastBitmapPosition(
  bytes: Buffer,
  descriptors: DataView,
  offsets: DataView,
  container: number,
): bigint {
  const descriptor = descriptors.getUint8(container);
  const start = offsets.getUint32(
    container * Uint32Array.BYTES_PER_ELEMENT,
    true,
  );
  let last: number;
  if (descriptor >= denseBytes) {
    last = positionsPerContainer - 1;
    const bytesView = byteView(bytes);
    while (!denseContains(bytesView, start, last)) {
      last--;
    }
  } else {
    last = byteView(bytes).getUint8(start + descriptor - 1);
  }
  return BigInt(container * positionsPerContainer + last);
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
  const descriptorsView = byteView(descriptors);
  const offsets = new Uint32Array(count);
  const offsetsView = byteView(offsets);
  let offset = decodeDescriptors(bytes, descriptors);
  let actual = 0;
  let lastContainer = -1;
  for (let container = 0; container < count; container++) {
    const descriptor = descriptorsView.getUint8(container);
    const start = offset;
    offsetsView.setUint32(
      container * Uint32Array.BYTES_PER_ELEMENT,
      start,
      true,
    );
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
      const bytesView = byteView(bytes);
      for (let index = start + 1; index < offset; index++) {
        if (bytesView.getUint8(index) <= bytesView.getUint8(index - 1)) {
          throw new IcebergError(
            'CORRUPT_DATA',
            'Unordered Mumbling sparse container',
          );
        }
      }
      actual += descriptor;
    } else {
      const bytesView = byteView(bytes);
      let set = 0;
      for (let index = start; index < offset; index++) {
        set += countByteBits(bytesView.getUint8(index));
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
  const lastPosition = lastContainer >= 0
    ? lastBitmapPosition(bytes, descriptorsView, offsetsView, lastContainer)
    : -1n;
  return {
    cardinality,
    lastPosition,
    has(position) {
      if (position < 0n || position >= BigInt(count * positionsPerContainer)) {
        return false;
      }
      const n = Number(position);
      const container = n >>> 8;
      const descriptor = descriptorsView.getUint8(container);
      const start = offsetsView.getUint32(
        container * Uint32Array.BYTES_PER_ELEMENT,
        true,
      );
      const value = n & 255;
      return descriptor >= 32
        ? denseContains(byteView(bytes), start, value)
        : bytes.subarray(start, start + descriptor).includes(value);
    },
    *positions(): IterableIterator<bigint, void, unknown> {
      const bytesView = byteView(bytes);
      for (let container = 0; container < count; container++) {
        const descriptor = descriptorsView.getUint8(container);
        const start = offsetsView.getUint32(
          container * Uint32Array.BYTES_PER_ELEMENT,
          true,
        );
        const base = container * positionsPerContainer;
        if (descriptor < 32) {
          for (let index = 0; index < descriptor; index++) {
            yield BigInt(base + bytesView.getUint8(start + index));
          }
        } else {
          for (let value = 0; value < positionsPerContainer; value++) {
            if (denseContains(bytesView, start, value)) {
              yield BigInt(base + value);
            }
          }
        }
      }
    },
  };
}
