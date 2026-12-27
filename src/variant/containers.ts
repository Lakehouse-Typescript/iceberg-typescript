import { requiredValue } from '../required-value.js';
import { IcebergError } from '../errors.js';
import { decodeUtf8 } from '../values/index.js';
import type { Variant } from './index.js';

export interface VariantDictionary {
  names: string[];
  ids: Map<string, number>;
}

const bufferView = (bytes: Uint8Array) =>
  Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength);

export function variantDictionary(metadata: Uint8Array): VariantDictionary {
  const bytes = bufferView(metadata);
  const header = bytes[0];
  if (header === undefined || (header & 15) !== 1) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      'Unsupported Variant metadata version',
    );
  }
  const width = (header >>> 6) + 1;
  if (bytes.length < 1 + 2 * width) {
    throw new IcebergError('CORRUPT_DATA', 'Truncated Variant dictionary');
  }
  const count = bytes.readUIntLE(1, width);
  const start = 1 + (count + 2) * width;
  if (start > bytes.length || bytes.readUIntLE(1 + width, width) !== 0) {
    throw new IcebergError('CORRUPT_DATA', 'Invalid Variant dictionary');
  }
  const names: string[] = [];
  const ids = new Map<string, number>();
  let offset = 0;
  for (let i = 0; i < count; i++) {
    const end = bytes.readUIntLE(1 + (i + 2) * width, width);
    if (end < offset || start + end > bytes.length) {
      throw new IcebergError(
        'CORRUPT_DATA',
        'Invalid Variant dictionary offset',
      );
    }
    const name = decodeUtf8(bytes.subarray(start + offset, start + end));
    names.push(name);
    if (!ids.has(name)) {
      ids.set(name, i);
    }
    offset = end;
  }
  if (start + offset !== bytes.length) {
    throw new IcebergError('CORRUPT_DATA', 'Invalid Variant dictionary size');
  }
  return { names, ids };
}

export interface Member {
  id: number;
  bytes: Uint8Array;
}

// Most writers store values in field order. Only allocate and sort
// offsets when the physical order differs from the field order.
function physicalFieldOrder(
  count: number,
  offsetAt: (index: number) => number,
): { position: number; offset: number }[] | undefined {
  let previous = -1;
  for (let i = 0; i < count; i++) {
    const current = offsetAt(i);
    if (current < previous) {
      return Array.from({ length: count }, (_, position) => ({
        position,
        offset: offsetAt(position),
      })).sort((left, right) => left.offset - right.offset);
    }
    previous = current;
  }
  return undefined;
}

export function variantObjectMembers(
  value: Uint8Array,
  dict: VariantDictionary,
): Map<string, Member> {
  const bytes = bufferView(value);
  const header = bytes[0];
  if (header === undefined || (header & 3) !== 2) {
    throw new IcebergError(
      'CORRUPT_DATA',
      'A partially shredded Variant must have an object value',
    );
  }
  const countWidth = header & 64 ? 4 : 1;
  const offsetWidth = ((header >>> 2) & 3) + 1;
  const idWidth = ((header >>> 4) & 3) + 1;
  if (bytes.length < 1 + countWidth + offsetWidth) {
    throw new IcebergError('CORRUPT_DATA', 'Truncated Variant object');
  }
  const count = bytes.readUIntLE(1, countWidth);
  const offsets = 1 + countWidth + count * idWidth;
  const start = offsets + (count + 1) * offsetWidth;
  if (
    start > bytes.length ||
    bytes.readUIntLE(offsets + count * offsetWidth, offsetWidth) !==
      bytes.length - start
  ) {
    throw new IcebergError('CORRUPT_DATA', 'Invalid Variant object size');
  }
  if (count === 0 && start !== bytes.length) {
    throw new IcebergError('CORRUPT_DATA', 'Invalid empty Variant object');
  }
  const offsetAt = (index: number) =>
    bytes.readUIntLE(offsets + index * offsetWidth, offsetWidth);
  const order = physicalFieldOrder(count, offsetAt);
  let offset = order?.[0]?.offset ?? offsetAt(0);
  if (offset !== 0) {
    throw new IcebergError('CORRUPT_DATA', 'Invalid Variant object offset');
  }
  const fields = new Map<string, Member>();
  for (let index = 0; index < count; index++) {
    const position = order?.[index]?.position ?? index;
    const id = bytes.readUIntLE(1 + countWidth + position * idWidth, idWidth);
    const name = dict.names[id];
    const end = order?.[index + 1]?.offset ?? offsetAt(index + 1);
    if (
      name === undefined ||
      fields.has(name) ||
      end <= offset ||
      start + end > bytes.length
    ) {
      throw new IcebergError('CORRUPT_DATA', 'Invalid Variant object member');
    }
    fields.set(name, {
      id,
      bytes: bytes.subarray(start + offset, start + end),
    });
    offset = end;
  }
  return fields;
}

export function* variantArrayItems(
  value: Uint8Array,
): IterableIterator<Uint8Array, void, unknown> {
  const bytes = bufferView(value);
  const header = bytes[0];
  if (header === undefined || (header & 3) !== 3) {
    throw new IcebergError('CORRUPT_DATA', 'Expected a Variant array');
  }
  const countWidth = header & 16 ? 4 : 1;
  const offsetWidth = ((header >>> 2) & 3) + 1;
  if (bytes.length < 1 + countWidth + offsetWidth) {
    throw new IcebergError('CORRUPT_DATA', 'Truncated Variant array');
  }
  const count = bytes.readUIntLE(1, countWidth);
  const offsets = 1 + countWidth;
  const start = offsets + (count + 1) * offsetWidth;
  const length = bytes.length - start;
  if (
    length < 0 ||
    bytes.readUIntLE(offsets, offsetWidth) !== 0 ||
    bytes.readUIntLE(offsets + count * offsetWidth, offsetWidth) !== length
  ) {
    throw new IcebergError('CORRUPT_DATA', 'Invalid Variant array offsets');
  }
  let offset = 0;
  for (let i = 1; i <= count; i++) {
    const end = bytes.readUIntLE(offsets + i * offsetWidth, offsetWidth);
    if (end <= offset || end > length) {
      throw new IcebergError('CORRUPT_DATA', 'Invalid Variant array element');
    }
    yield bytes.subarray(start + offset, start + end);
    offset = end;
  }
}

function unsignedWidth(value: number): number {
  if (value <= 0xff) {
    return 1;
  }
  if (value <= 0xffff) {
    return 2;
  }
  if (value <= 0xffffff) {
    return 3;
  }
  if (value <= 0xffffffff) {
    return 4;
  }
  throw new IcebergError('DATA_SIZE_LIMIT', 'Variant value is too large');
}

export function encodeVariantDictionary(names: readonly string[]): Uint8Array {
  const values = names.map((name) => Buffer.from(name, 'utf8'));
  const size = values.reduce((length, name) => length + name.length, 0);
  const width = unsignedWidth(Math.max(names.length, size));
  const start = 1 + (names.length + 2) * width;
  const bytes = Buffer.alloc(start + size);
  bytes.writeUIntLE(names.length, 1, width);
  let sorted = true;
  let offset = 0;
  let previous: Uint8Array | undefined;
  for (const [index, value] of values.entries()) {
    if (sorted && previous && Buffer.compare(previous, value) >= 0) {
      sorted = false;
    }
    bytes.writeUIntLE(offset, 1 + (index + 1) * width, width);
    bytes.set(value, start + offset);
    offset += value.length;
    previous = value;
  }
  bytes[0] = 1 | (sorted ? 0x10 : 0) | ((width - 1) << 6);
  bytes.writeUIntLE(size, 1 + (names.length + 1) * width, width);
  return bytes;
}

export function unpackVariant(input: Uint8Array): Variant {
  const bytes = bufferView(input);
  const header = bytes[0];
  if (header === undefined || (header & 15) !== 1) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      'Unsupported Variant metadata version',
    );
  }
  const width = (header >>> 6) + 1;
  if (bytes.length < 1 + 2 * width) {
    throw new IcebergError('CORRUPT_DATA', 'Truncated Variant dictionary');
  }
  const count = bytes.readUIntLE(1, width);
  const endOfOffsets = 1 + (count + 2) * width;
  if (endOfOffsets >= bytes.length) {
    throw new IcebergError('CORRUPT_DATA', 'Truncated Variant dictionary');
  }
  const prefix = endOfOffsets + bytes.readUIntLE(endOfOffsets - width, width);
  if (prefix >= bytes.length) {
    throw new IcebergError('CORRUPT_DATA', 'Truncated Variant bounds');
  }
  return { metadata: bytes.subarray(0, prefix), value: bytes.subarray(prefix) };
}

export function encodeContainer(values: Uint8Array[], ids?: number[]): Buffer {
  const size = values.reduce((length, value) => length + value.length, 0);
  const offsetWidth = unsignedWidth(size);
  const idWidth = ids
    ? unsignedWidth(ids.reduce((max, id) => Math.max(max, id), 0))
    : 0;
  const countWidth = values.length > 255 ? 4 : 1;
  const layout = (offsetWidth - 1) | (idWidth ? (idWidth - 1) << 2 : 0);
  let large: 0 | 4 | 16;
  if (countWidth === 4) {
    if (ids) {
      large = 16;
    } else {
      large = 4;
    }
  } else {
    large = 0;
  }
  const offsets = 1 + countWidth + values.length * idWidth;
  const start = offsets + (values.length + 1) * offsetWidth;
  const result = Buffer.alloc(start + size);
  result[0] = ((layout | large) << 2) | (ids ? 2 : 3);
  result.writeUIntLE(values.length, 1, countWidth);
  let offset = 0;
  for (const [index, value] of values.entries()) {
    if (ids) {
      const id = requiredValue(ids[index], "encodeContainer ids element");
      result.writeUIntLE(id, 1 + countWidth + index * idWidth, idWidth);
    }
    result.writeUIntLE(offset, offsets + index * offsetWidth, offsetWidth);
    result.set(value, start + offset);
    offset += value.length;
  }
  result.writeUIntLE(size, offsets + values.length * offsetWidth, offsetWidth);
  return result;
}

export function emptyVariantObject(): Variant {
  return { metadata: Buffer.of(1, 0, 0), value: encodeContainer([], []) };
}

export function encodeVariantObject(
  fields: ReadonlyMap<string, Member>,
): Buffer {
  const sorted = [...fields]
    .map(([name, member]) => ({ ...member, name: Buffer.from(name) }))
    .sort((left, right) => Buffer.compare(left.name, right.name));
  return encodeContainer(
    sorted.map((member) => member.bytes),
    sorted.map((member) => member.id),
  );
}
