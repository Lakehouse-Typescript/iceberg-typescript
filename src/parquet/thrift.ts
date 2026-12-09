import { IcebergError } from '../errors.js';
import { ByteWriter } from './write/pages/byte-writer.js';

export const enum Compact {
  True = 1,
  False,
  Byte,
  Short,
  Int,
  Long,
  Double,
  Binary,
  List,
  Struct = 12,
}
export class WireNumber {
  constructor(
    readonly type: Compact.Byte | Compact.Short | Compact.Double,
    readonly value: number,
  ) {}
}

interface CompactReader {
  view: DataView;
  offset: number;
}

export type WireStruct = { [key: `field_${number}`]: unknown };
const compactFieldNames = Array.from({ length: 64 },
  (_, id): keyof WireStruct => `field_${id}`);

const maximumNesting = 256;
const maximumListLength = 1_000_000;

export function wireList(value: unknown): unknown[] | undefined {
  return Array.isArray(value) ? value : undefined;
}

function isWireStruct(value: unknown): value is WireStruct {
  return (
    value !== null &&
    typeof value === 'object' &&
    !Array.isArray(value) &&
    !ArrayBuffer.isView(value) &&
    !(value instanceof WireNumber)
  );
}

export function wireStruct(value: unknown): WireStruct | undefined {
  return isWireStruct(value) ? value : undefined;
}

export function wireStructures(
  value: unknown,
  label: string,
): readonly WireStruct[] {
  const items = wireList(value);
  if (!items?.every(isWireStruct)) {
    throw new IcebergError('CORRUPT_DATA', `Invalid Parquet ${label}`);
  }
  return items;
}

function requireBytes(reader: CompactReader, length: number): void {
  if (length > reader.view.byteLength - reader.offset) {
    throw new IcebergError('CORRUPT_DATA', 'Truncated Parquet Thrift value');
  }
}

function readByte(reader: CompactReader): number {
  requireBytes(reader, 1);
  return reader.view.getUint8(reader.offset++);
}

function readVarInt(reader: CompactReader): number {
  let value = 0;
  for (let shift = 0; shift < 28; shift += 7) {
    const byte = readByte(reader);
    value |= (byte & 0x7f) << shift;
    if (byte < 128) {
      return value >>> 0;
    }
  }
  const byte = readByte(reader);
  if (byte > 0x0f) {
    throw new IcebergError(
      'CORRUPT_DATA',
      'Parquet Thrift varint exceeds 32 bits',
    );
  }
  value |= byte << 28;
  return value >>> 0;
}

function readSignedInt(reader: CompactReader): number {
  const value = readVarInt(reader);
  return (value >>> 1) ^ -(value & 1);
}

function checkedShort(value: number): number {
  if (value < -32768 || value > 32767) {
    throw new IcebergError(
      'CORRUPT_DATA',
      'Parquet Thrift short is out of range',
    );
  }
  return value;
}

function readLong(reader: CompactReader): bigint {
  const first = readByte(reader);
  if (first < 128) {
    return BigInt((first >>> 1) ^ -(first & 1));
  }
  let low = first & 0x7f;
  for (let shift = 7; shift < 28; shift += 7) {
    const byte = readByte(reader);
    low |= (byte & 0x7f) << shift;
    if (byte < 128) {
      return BigInt((low >>> 1) ^ -(low & 1));
    }
  }
  // The fifth byte spans the two 32-bit words.
  const middle = readByte(reader);
  low |= (middle & 0x0f) << 28;
  let high = (middle & 0x7f) >>> 4;
  if (middle >= 128) {
    for (let shift = 3; shift <= 31; shift += 7) {
      const byte = readByte(reader);
      if (shift === 31 && byte > 1) {
        throw new IcebergError(
          'CORRUPT_DATA',
          'Parquet Thrift varint exceeds 64 bits',
        );
      }
      high |= (byte & 0x7f) << shift;
      if (byte < 128) {
        break;
      }
    }
  }
  high >>>= 0;
  const negative = low & 1;
  if (high < 0x400000) {
    const magnitude = high * 0x80000000 + (low >>> 1);
    return BigInt(negative ? -magnitude - 1 : magnitude);
  }
  const magnitude = (BigInt(high) << 31n) | BigInt(low >>> 1);
  return negative ? ~magnitude : magnitude;
}

function readCompactValue(
  reader: CompactReader,
  type: number,
  depth: number,
): unknown {
  switch (type) {
    case Compact.True:
      return true;
    case Compact.False:
      return false;
    case Compact.Byte: {
      const byte = readByte(reader);
      return byte < 128 ? byte : byte - 256;
    }
    case Compact.Short:
      return checkedShort(readSignedInt(reader));
    case Compact.Int:
      return readSignedInt(reader);
    case Compact.Long:
      return readLong(reader);
    case Compact.Double: {
      requireBytes(reader, 8);
      const value = reader.view.getFloat64(reader.offset, true);
      reader.offset += 8;
      return value;
    }
    case Compact.Binary: {
      const length = readVarInt(reader);
      if (length > reader.view.byteLength - reader.offset) {
        throw new IcebergError(
          'CORRUPT_DATA',
          'Invalid Parquet Thrift binary length',
        );
      }
      const bytes = new Uint8Array(
        reader.view.buffer,
        reader.view.byteOffset + reader.offset,
        length,
      );
      reader.offset += length;
      return bytes;
    }
    case Compact.List: {
      if (depth >= maximumNesting) {
        throw new IcebergError(
          'DATA_SIZE_LIMIT',
          'Parquet Thrift nesting is too deep',
        );
      }
      const start = readByte(reader);
      const element = start & 0x0f;
      const size = start >>> 4;
      const length = size === 15 ? readVarInt(reader) : size;
      if (length > maximumListLength) {
        throw new IcebergError(
          'DATA_SIZE_LIMIT',
          'Parquet Thrift list is too large',
        );
      }
      if (length > reader.view.byteLength - reader.offset) {
        throw new IcebergError(
          'CORRUPT_DATA',
          'Invalid Parquet Thrift list length',
        );
      }
      const values = new Array<unknown>(length);
      if (element === Compact.True || element === Compact.False) {
        for (let index = 0; index < length; index++) {
          const value = reader.view.getUint8(reader.offset++);
          // Older Parquet writers can use 0 for false with a BOOLEAN_FALSE list
          // header.
          const legacyFalse = element === Compact.False && value === 0;
          if (
            value !== Compact.True &&
            value !== Compact.False &&
            !legacyFalse
          ) {
            throw new IcebergError(
              'CORRUPT_DATA',
              'Invalid Parquet Thrift boolean',
            );
          }
          values[index] = value === Compact.True;
        }
      } else {
        for (let index = 0; index < length; index++) {
          values[index] = readCompactValue(reader, element, depth + 1);
        }
      }
      return values;
    }
    case Compact.Struct:
      return readCompactStruct(reader, depth + 1);
    default:
      throw new IcebergError(
        'UNSUPPORTED_FEATURE',
        `Unsupported Parquet Thrift type ${type}`,
      );
  }
}

export function readCompactStruct(
  reader: CompactReader,
  depth = 0,
): WireStruct {
  if (depth >= maximumNesting) {
    throw new IcebergError(
      'DATA_SIZE_LIMIT',
      'Parquet Thrift nesting is too deep',
    );
  }
  const struct: WireStruct = {};
  let field = 0;
  while (reader.offset < reader.view.byteLength) {
    const header = reader.view.getUint8(reader.offset++);
    if (header === 0) {
      return struct;
    }
    const delta = header >>> 4;
    field = checkedShort(delta ? field + delta : readSignedInt(reader));
    const key = compactFieldNames[field] ?? `field_${field}`;
    struct[key] = readCompactValue(reader, header & 0x0f, depth);
  }
  throw new IcebergError(
    'CORRUPT_DATA',
    'Parquet Thrift struct ended without STOP',
  );
}

function compactType(value: unknown): Compact {
  if (value === true) {
    return Compact.True;
  }
  if (value === false) {
    return Compact.False;
  }
  if (value instanceof WireNumber) {
    return value.type;
  }
  if (typeof value === 'number') {
    return Number.isInteger(value) ? Compact.Int : Compact.Double;
  }
  if (typeof value === 'bigint') {
    return Compact.Long;
  }
  if (value instanceof Uint8Array || typeof value === 'string') {
    return Compact.Binary;
  }
  if (Array.isArray(value)) {
    return Compact.List;
  }
  if (value && typeof value === 'object') {
    return Compact.Struct;
  }
  throw new IcebergError(
    'UNSUPPORTED_FEATURE',
    'Unsupported Parquet Thrift value',
  );
}

const commonFieldIds = new Map(
  Array.from({ length: 32 }, (_, index): [string, number] => [
    `field_${index + 1}`,
    index + 1,
  ]),
);

class CompactWriter {
  constructor(
    private readonly output: ByteWriter,
    private readonly fieldsInOrder: boolean,
  ) {}

  private writeField(id: number, item: unknown, previous: number): void {
    const type = compactType(item);
    const delta = id - previous;
    if (delta <= 0 || !Number.isInteger(delta)) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        'Invalid Parquet Thrift field ID',
      );
    }
    this.output.appendUint8(delta <= 15 ? (delta << 4) | type : type);
    if (delta > 15) {
      this.output.appendZigZag(id);
    }
    this.write(item, type);
  }

  private writeList(field: unknown): void {
    const items = wireList(field);
    if (!items) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        'Expected a Parquet Thrift list',
      );
    }
    const first = items.length ? compactType(items[0]) : Compact.Byte;
    const element = first === Compact.False ? Compact.True : first;
    this.output.appendUint8((Math.min(items.length, 15) << 4) | element);
    if (items.length >= 15) {
      this.output.appendVarInt(items.length);
    }
    if (element === Compact.True) {
      for (const item of items) {
        this.output.appendUint8(item ? Compact.True : Compact.False);
      }
    } else {
      for (const item of items) {
        this.write(item, element);
      }
    }
  }

  private writeOrdered(struct: WireStruct): void {
    const values: Record<string, unknown> = struct;
    let previous = 0;
    for (const name of Object.keys(values)) {
      const item = values[name];
      if (item === undefined) {
        continue;
      }
      const id = commonFieldIds.get(name) ?? Number(name.slice(6));
      this.writeField(id, item, previous);
      previous = id;
    }
  }

  private writeSorted(struct: WireStruct): void {
    const fields: { id: number; item: unknown }[] = [];
    let previous = 0;
    let ascending = true;
    for (const [name, item] of Object.entries(struct)) {
      if (item === undefined) {
        continue;
      }
      const id = Number(name.slice(6));
      if (id <= previous) {
        ascending = false;
      }
      previous = id;
      fields.push({ id, item });
    }
    if (!ascending) {
      fields.sort((a, b) => a.id - b.id);
    }
    previous = 0;
    for (const { id, item } of fields) {
      this.writeField(id, item, previous);
      previous = id;
    }
  }

  private writeStruct(field: unknown): void {
    const struct = wireStruct(field);
    if (!struct) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        'Expected a Parquet Thrift struct',
      );
    }
    if (this.fieldsInOrder) {
      this.writeOrdered(struct);
    } else {
      this.writeSorted(struct);
    }
    this.output.appendUint8(0);
  }

  write(field: unknown, type: Compact): void {
    switch (type) {
      case Compact.True:
      case Compact.False:
        return;
      case Compact.Byte:
      case Compact.Short: {
        if (!(field instanceof WireNumber)) {
          throw new IcebergError(
            'INVALID_ARGUMENT',
            'Expected a Parquet Thrift byte or short',
          );
        }
        if (type === Compact.Byte) {
          this.output.appendUint8(field.value);
        } else {
          this.output.appendZigZag(field.value);
        }
        return;
      }
      case Compact.Int:
      case Compact.Long:
        if (typeof field !== 'number' && typeof field !== 'bigint') {
          throw new IcebergError(
            'INVALID_ARGUMENT',
            'Expected a Parquet Thrift integer',
          );
        }
        this.output.appendZigZag(field);
        return;
      case Compact.Double: {
        const value = field instanceof WireNumber ? field.value : field;
        if (typeof value !== 'number') {
          throw new IcebergError(
            'INVALID_ARGUMENT',
            'Expected a Parquet Thrift double',
          );
        }
        this.output.appendFloat64(value);
        return;
      }
      case Compact.Binary: {
        if (typeof field === 'string') {
          this.output.appendUtf8WithLength(field);
          return;
        }
        if (!(field instanceof Uint8Array)) {
          throw new IcebergError(
            'INVALID_ARGUMENT',
            'Expected Parquet Thrift binary data',
          );
        }
        this.output.appendVarInt(field.length);
        this.output.appendBytes(field);
        return;
      }
      case Compact.List:
        this.writeList(field);
        return;
      case Compact.Struct:
        this.writeStruct(field);
        return;
    }
  }
}

/**
 * File writers can stream structs whose fields are already in numeric order.
 */
export function writeCompactStruct(
  output: ByteWriter,
  value: Record<string, unknown>,
  fieldsInOrder = false,
): void {
  new CompactWriter(output, fieldsInOrder).write(value, Compact.Struct);
}

export function compactStruct(value: Record<string, unknown>): Uint8Array {
  const output = new ByteWriter();
  writeCompactStruct(output, value);
  return output.getBytes();
}
