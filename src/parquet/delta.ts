import { requiredValue } from '../required-value.js';
import { IcebergError } from '../errors.js';
import { INT_MAX } from '../metadata/schema/values.js';
import { bytesPerMebibyte } from '../units/bytes.js';
import type { DecodedArray } from './types.js';
import type { ByteWriter as Writer } from './write/pages/byte-writer.js';
import { packUnsigned32 } from './hybrid-encoding.js';

const blockSize = 128;
const miniBlockSize = 32;
const miniBlocks = blockSize / miniBlockSize;

function deltaHeader(
  writer: Writer,
  count: number,
  first: number | bigint,
): void {
  writer.appendVarInt(blockSize);
  writer.appendVarInt(miniBlocks);
  writer.appendVarInt(count);
  writer.appendZigZag(first);
}

export function writeConstantInt64Delta(
  writer: Writer,
  count: number,
  first: bigint,
  delta: bigint,
): void {
  deltaHeader(writer, count, first);
  for (let remaining = count - 1; remaining > 0; remaining -= blockSize) {
    writer.appendZigZag(delta);
    writer.appendUint32(0);
  }
}

function int32(value: unknown): number {
  if (typeof value === 'number' && value === (value | 0)) {
    return value;
  }
  throw new IcebergError(
    'INVALID_ARGUMENT',
    `Expected a Parquet INT32 value, got ${value}`,
  );
}

function int64(value: unknown): bigint {
  if (typeof value === 'bigint') {
    return value;
  }
  throw new IcebergError(
    'INVALID_ARGUMENT',
    `Expected a Parquet INT64 value, got ${value}`,
  );
}

export function constantInt32Delta(
  values: Int32Array,
  start: number,
  end: number,
  first: number,
): number | undefined {
  const second = requiredValue(
    values[start + 1],
    "constantInt32Delta values element",
  );
  const delta = (second - first) | 0;
  if (((first + (end - start - 1) * delta) | 0) !== values[end - 1]) {
    return;
  }
  let previous = second;
  for (let index = start + 2; index < end; index++) {
    const value = requiredValue(
      values[index],
      "constantInt32Delta values element",
    );
    if (((value - previous) | 0) !== delta) {
      return;
    }
    previous = value;
  }
  return delta;
}

function repeatedInt32Delta(
  values: DecodedArray,
  start: number,
  end: number,
  first: number,
  verifiedDelta: number | undefined,
): number | undefined {
  const length = end - start;
  if (start < 0 || end > values.length || length < 64 || length > 1_048_576) {
    return;
  }
  if (verifiedDelta !== undefined) {
    return verifiedDelta;
  }
  if (values instanceof Int32Array && values.buffer instanceof ArrayBuffer) {
    return constantInt32Delta(values, start, end, first);
  }
}

function writePackedInt32Block(
  writer: Writer,
  count: number,
  min: number,
  deltas: Int32Array,
  adjusted: Uint32Array,
  widths: Uint8Array,
  packed: Uint8Array,
): void {
  writer.appendZigZag(min);
  for (let block = 0; block < miniBlocks; block++) {
    const start = block * miniBlockSize;
    const end = Math.min(start + miniBlockSize, count);
    let mask = 0;
    for (let slot = start; slot < end; slot++) {
      const delta = requiredValue(
        deltas[slot],
        "writePackedInt32Block deltas element",
      );
      const value = delta - min;
      adjusted[slot] = value;
      mask |= value;
    }
    widths[block] = 32 - Math.clz32(mask);
  }
  writer.appendBytes(widths);
  for (const [block, width] of widths.entries()) {
    if (!width) {
      continue;
    }
    const start = block * miniBlockSize;
    const bytes = packed.subarray(0, width * 4);
    packUnsigned32(
      bytes,
      adjusted,
      start,
      Math.min(start + miniBlockSize, count),
      width,
    );
    writer.appendBytes(bytes);
  }
}

function repeatedInt32Bounds(
  first: number,
  last: number,
  length: number,
  delta: number,
  capture: boolean,
): readonly [number, number] | undefined {
  if (capture && last - first === (length - 1) * delta) {
    return delta >= 0 ? [first, last] : [last, first];
  }
}

export function writeDeltaInt32(
  writer: Writer,
  values: DecodedArray,
  start = 0,
  end = values.length,
  captureBounds = false,
  verifiedDelta?: number,
): readonly [number, number] | undefined {
  const length = end - start;
  let previous = length ? int32(values[start]) : 0;
  const firstValue = previous;
  let ascending = captureBounds;
  let descending = captureBounds;
  deltaHeader(writer, length, previous);
  if (length < 2) {
    return captureBounds && length === 1 ? [previous, previous] : undefined;
  }

  const repeated = repeatedInt32Delta(
    values, start, end, firstValue, verifiedDelta,
  );
  if (repeated !== undefined) {
    for (let remaining = length - 1; remaining > 0; remaining -= blockSize) {
      writer.appendZigZag(repeated);
      writer.appendUint32(0);
    }
    return repeatedInt32Bounds(
      firstValue, int32(values[end - 1]), length, repeated, captureBounds,
    );
  }
  const deltas = new Int32Array(blockSize);
  const adjusted = new Uint32Array(deltas.buffer);
  const widths = new Uint8Array(miniBlocks);
  const packed = new Uint8Array(miniBlockSize * 4);
  let index = start + 1;
  while (index < end) {
    const count = Math.min(blockSize, end - index);
    const before = previous;
    const first = int32(values[index++]);
    const firstDelta = (first - previous) | 0;
    previous = first;
    let slot = 1;
    let delta = firstDelta;
    for (; slot < count; slot++) {
      const value = int32(values[index++]);
      delta = (value - previous) | 0;
      previous = value;
      if (delta !== firstDelta) {
        break;
      }
    }
    if (slot === count) {
      if (ascending || descending) {
        // Compare the actual distance to detect an INT32 wrap inside the block.
        const aligned = previous - before === count * firstDelta;
        ascending &&= aligned && firstDelta >= 0;
        descending &&= aligned && firstDelta <= 0;
      }
      writer.appendZigZag(firstDelta);
      writer.appendUint32(0);
      continue;
    }
    ascending = descending = false;
    deltas.fill(firstDelta, 0, slot);
    deltas[slot++] = delta;
    let min = Math.min(firstDelta, delta);
    for (; slot < count; slot++, index++) {
      const value = int32(values[index]);
      const delta = (value - previous) | 0;
      deltas[slot] = delta;
      min = Math.min(min, delta);
      previous = value;
    }
    writePackedInt32Block(
      writer, count, min, deltas, adjusted, widths, packed,
    );
  }
  if (ascending) {
    return [firstValue, previous];
  }
  if (descending) {
    return [previous, firstValue];
  }
}

function packUnsigned64(
  bytes: Uint8Array,
  values: BigUint64Array,
  start: number,
  end: number,
  width: number,
): void {
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  let offset = 0;
  let word = 0n;
  let used = 0;
  for (let index = start; index < end; index++) {
    const value = requiredValue(values[index], "packUnsigned64 values element");
    word |= value << BigInt(used);
    const bits = used + width;
    if (bits < 64) {
      used = bits;
    } else {
      view.setBigUint64(offset, word, true);
      offset += 8;
      word >>= 64n;
      used = bits - 64;
    }
  }
  for (; used > 0; used -= 8) {
    bytes[offset++] = Number(word & 0xffn);
    word >>= 8n;
  }
  bytes.fill(0, offset);
}

export function writeDeltaInt64(writer: Writer, values: DecodedArray): void {
  let previous = values.length ? int64(values[0]) : 0n;
  deltaHeader(writer, values.length, previous);
  if (values.length < 2) {
    return;
  }

  const deltas = new BigInt64Array(blockSize);
  const adjusted = new BigUint64Array(deltas.buffer);
  const widths = new Uint8Array(miniBlocks);
  const packed = new Uint8Array(miniBlockSize * 8);
  let index = 1;
  while (index < values.length) {
    const count = Math.min(blockSize, values.length - index);
    let min = (1n << 63n) - 1n;
    let max = -(1n << 63n);
    for (let slot = 0; slot < count; slot++, index++) {
      const value = int64(values[index]);
      const delta = BigInt.asIntN(64, value - previous);
      deltas[slot] = delta;
      if (delta < min) {
        min = delta;
      }
      if (delta > max) {
        max = delta;
      }
      previous = value;
    }
    writer.appendZigZag(min);
    if (min === max) {
      writer.appendUint32(0);
      continue;
    }
    for (let block = 0; block < miniBlocks; block++) {
      const start = block * miniBlockSize;
      const end = Math.min(start + miniBlockSize, count);
      let mask = 0n;
      for (let slot = start; slot < end; slot++) {
        const delta = requiredValue(
          deltas[slot],
          "writeDeltaInt64 deltas element",
        );
        const value = delta - min;
        adjusted[slot] = value;
        mask |= value;
      }
      const upper = Number(mask >> 32n);
      widths[block] = upper
        ? 64 - Math.clz32(upper)
        : 32 - Math.clz32(Number(mask));
    }
    writer.appendBytes(widths);
    for (const [block, width] of widths.entries()) {
      if (!width) {
        continue;
      }
      const start = block * miniBlockSize;
      const bytes = packed.subarray(0, width * 4);
      packUnsigned64(
        bytes,
        adjusted,
        start,
        Math.min(start + miniBlockSize, count),
        width,
      );
      writer.appendBytes(bytes);
    }
  }
}

export function writeDeltaBytes(
  writer: Writer,
  values: DecodedArray,
  usePrefixes: boolean,
): void {
  const prefixes = usePrefixes ? new Int32Array(values.length) : undefined;
  const lengths = new Int32Array(values.length);
  let previous: Uint8Array | undefined;
  for (let index = 0; index < values.length; index++) {
    const value = values[index];
    if (!(value instanceof Uint8Array)) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        'Expected bytes for Parquet delta byte-array encoding',
      );
    }
    if (value.length > INT_MAX) {
      throw new IcebergError(
        'DATA_SIZE_LIMIT',
        'Parquet delta byte-array value exceeds INT32 length',
      );
    }
    let prefix = 0;
    if (prefixes) {
      if (previous) {
        const limit = Math.min(value.length, previous.length);
        while (prefix < limit && value[prefix] === previous[prefix]) {
          prefix++;
        }
      }
      prefixes[index] = prefix;
      previous = value;
    }
    lengths[index] = value.length - prefix;
  }
  if (prefixes) {
    writeDeltaInt32(writer, prefixes);
  }
  writeDeltaInt32(writer, lengths);
  for (let index = 0; index < values.length; index++) {
    const value = values[index];
    if (!(value instanceof Uint8Array)) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        'Expected bytes for Parquet delta byte-array encoding',
      );
    }
    const prefix = prefixes?.[index] ?? 0;
    writer.appendBytes(prefix ? value.subarray(prefix) : value);
  }
}

// Packing keeps prefix comparisons and suffix copies in byte buffers.
function writePackedDeltaAscii(
  writer: Writer,
  values: readonly (string | null | undefined)[],
  start: number,
  end: number,
  count: number,
): boolean {
  let size = 0;
  for (let row = start; row < end; row++) {
    size += values[row]?.length ?? 0;
    // Keep the temporary buffers bounded for unusually large pages.
    if (size > 4 * bytesPerMebibyte) {
      return false;
    }
  }
  const rows = start === 0 && end === values.length
    ? values : values.slice(start, end);
  const input = Buffer.from(rows.join(''), 'latin1');
  const suffixes = Buffer.allocUnsafe(size);
  const prefixes = new Int32Array(count);
  const lengths = new Int32Array(count);
  let previousStart = 0;
  let previousLength = 0;
  let position = 0;
  let output = 0;
  let index = 0;
  for (let row = start; row < end; row++) {
    const value = values[row];
    if (value == null) {
      continue;
    }
    const length = value.length;
    const limit = Math.min(length, previousLength);
    let prefix = 0;
    while (
      prefix < limit &&
      input[position + prefix] === input[previousStart + prefix]
    ) {
      prefix++;
    }
    prefixes[index] = prefix;
    const suffixLength = length - prefix;
    lengths[index++] = suffixLength;
    // Short suffixes are common for IDs and paths. Avoid constructing a
    // Buffer view per value, but keep the bulk copy for longer strings.
    if (suffixLength <= 32) {
      for (let i = prefix; i < length; i++) {
        suffixes[output++] = requiredValue(
          input[position + i], 'ASCII suffix byte',
        );
      }
    } else {
      const suffix = input.subarray(position + prefix, position + length);
      suffixes.set(suffix, output);
      output += suffixLength;
    }
    previousStart = position;
    previousLength = length;
    position += length;
  }
  writeDeltaInt32(writer, prefixes);
  writeDeltaInt32(writer, lengths);
  writer.appendBytes(suffixes.subarray(0, output));
  return true;
}

export function writeDeltaAscii(
  writer: Writer,
  values: readonly (string | null | undefined)[],
  start: number,
  end: number,
  count: number,
): void {
  if (
    count >= 1_024 &&
    end - start <= 65_536 &&
    writePackedDeltaAscii(writer, values, start, end, count)
  ) {
    return;
  }
  const prefixes = new Int32Array(count);
  const lengths = new Int32Array(count);
  const suffixes = new Array<string>(count);
  let previous = '';
  let index = 0;
  for (let row = start; row < end; row++) {
    const value = values[row];
    if (value == null) {
      continue;
    }
    let prefix = 0;
    const limit = Math.min(value.length, previous.length);
    while (
      prefix < limit &&
      value.charCodeAt(prefix) === previous.charCodeAt(prefix)
    ) {
      prefix++;
    }
    prefixes[index] = prefix;
    lengths[index] = value.length - prefix;
    suffixes[index++] = value.slice(prefix);
    previous = value;
  }
  writeDeltaInt32(writer, prefixes);
  writeDeltaInt32(writer, lengths);
  writer.appendBytes(Buffer.from(suffixes.join(''), 'latin1'));
}
