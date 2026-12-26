import { IcebergError } from '../../errors.js';
import { AvroCursor, AvroWriter } from '../records/datum.js';
import { compileLayout } from './compile-layout.js';
import type { AvroRecordReuseSlot } from '../records/readers.js';
import {
  avroLayoutName,
  longLayout,
  readAvroArray,
  readAvroMap,
  setAvroField,
} from './layout.js';
import type {
  ArrayProjection,
  Layout,
  ReadDatum,
  RecordField,
  RecordLayout,
} from './layout.js';
import { validateAvroSchema, type AvroSchema } from './index.js';
import { TruncatedAvroRecord } from '../container/wire-cursor.js';

export { readAvroCollection } from '../records/datum.js';
export type { AvroCursor as AvroArrayCursor } from '../records/datum.js';

interface DecodedDatum {
  readonly value: unknown;
  readonly offset: number;
}

export const skippedAvroRow = Symbol('skipped Avro row');

export class AvroDatumType {
  constructor(private readonly layout: Layout) {}

  createResolver(writer: AvroDatumType): ReadDatum {
    return new Resolver().build(this.layout, writer.layout);
  }

  recordReader(resolver?: ReadDatum): ReadDatum {
    return resolver ?? this.layout.read;
  }

  createFilteringReader(
    skip: (cursor: AvroCursor) => boolean,
    resolver?: ReadDatum,
  ): ReadDatum {
    const read = this.recordReader(resolver);
    return (cursor) => cursor.skipIf(skip) ? skippedAvroRow : read(cursor);
  }

  toBuffer(value: unknown, collectionItems?: number): Buffer {
    const writer = new AvroWriter(collectionItems);
    this.writeTo(writer, value);
    return writer.finish();
  }

  writeTo(writer: AvroWriter, value: unknown): void {
    this.layout.write(writer, value);
  }

  fromBuffer(bytes: Buffer, resolver?: ReadDatum): unknown {
    const { offset, value } = this.decode(bytes, 0, resolver);
    if (offset < 0) {
      throw new TruncatedAvroRecord();
    }
    if (offset !== bytes.length) {
      throw new IcebergError(
        'CORRUPT_DATA',
        'Unexpected data after Avro datum',
      );
    }
    return value;
  }

  decode(
    bytes: Buffer,
    offset = 0,
    resolver?: ReadDatum,
    collectionItems?: number,
  ): DecodedDatum {
    const cursor = new AvroCursor(bytes, offset, collectionItems);
    try {
      const read = resolver ?? this.layout.read;
      const value = read(cursor);
      return cursor.isValid()
        ? { value, offset: cursor.pos }
        : { value: undefined, offset: -1 };
    } catch (error) {
      if (error instanceof TruncatedAvroRecord) {
        return { value: undefined, offset: -1 };
      }
      throw error;
    }
  }
}

export const longType = new AvroDatumType(longLayout);

export function compile(schema: AvroSchema): AvroDatumType {
  validateAvroSchema(schema);
  return compileCheckedSchema(schema);
}

export function compileAvroArrayProjection(
  schema: AvroSchema,
  arrays: ArrayProjection,
  reuse?: ReadonlyMap<object, AvroRecordReuseSlot>,
): AvroDatumType {
  return new AvroDatumType(compileLayout(schema, true, arrays, reuse));
}

export function compileCheckedSchema(
  schema: AvroSchema,
  omitFieldDefaults = false,
): AvroDatumType {
  return new AvroDatumType(compileLayout(schema, omitFieldDefaults));
}

class IncompatibleSchema extends IcebergError<'INVALID_ARGUMENT'> {
  constructor(reader: Layout, writer: Layout) {
    super(
      'INVALID_ARGUMENT',
      'Cannot resolve Avro schema ' + avroLayoutName(writer) +
        ' as ' + avroLayoutName(reader),
    );
  }
}

function namedMatch(
  reader: { name: string; aliases: readonly string[] },
  writer: { name: string },
): boolean {
  return reader.name === writer.name ||
    reader.aliases.includes(writer.name);
}

class Resolver {
  private readonly cache = new Map<Layout, Map<Layout, ReadDatum>>();
  private readonly trail: Array<[Map<Layout, ReadDatum>, Layout]> = [];

  build(reader: Layout, writer: Layout): ReadDatum {
    let entries = this.cache.get(reader);
    if (entries === undefined) {
      entries = new Map();
      this.cache.set(reader, entries);
    }
    const previous = entries.get(writer);
    if (previous !== undefined) {
      return previous;
    }
    const start = this.trail.length;
    let read: ReadDatum = reader.read;
    const placeholder: ReadDatum = (cursor) => read(cursor);
    entries.set(writer, placeholder);
    this.trail.push([entries, writer]);
    try {
      read = this.bind(reader, writer);
      entries.set(writer, read);
      return read;
    } catch (error) {
      for (const [table, type] of this.trail.splice(start)) {
        table.delete(type);
      }
      throw error;
    }
  }

  private bind(reader: Layout, writer: Layout): ReadDatum {
    if (writer.kind === 'union') {
      const branches = writer.branches.map((branch) => {
        try {
          return this.build(reader, branch);
        } catch (error) {
          if (!(error instanceof IncompatibleSchema)) {
            throw error;
          }
          return undefined;
        }
      });
      if (branches.every((read) => read === undefined)) {
        throw new IncompatibleSchema(reader, writer);
      }
      return (cursor) => {
        const index = cursor.readLong();
        const read = branches[index];
        if (!read) {
          throw new IcebergError('CORRUPT_DATA', 'Invalid Avro union branch');
        }
        return read(cursor);
      };
    }
    if (reader.kind === 'union') {
      for (const [index, branch] of reader.branches.entries()) {
        try {
          const read = this.build(branch, writer);
          return (cursor) => reader.wrap(index, read(cursor));
        } catch (error) {
          if (!(error instanceof IncompatibleSchema)) {
            throw error;
          }
        }
      }
      throw new IncompatibleSchema(reader, writer);
    }
    if (reader.kind === 'record' && writer.kind === 'record') {
      return this.record(reader, writer);
    }
    if (reader.kind === 'array' && writer.kind === 'array') {
      const read = this.build(reader.items, writer.items);
      return (cursor) => readAvroArray(cursor, read);
    }
    if (reader.kind === 'map' && writer.kind === 'map') {
      const read = this.build(reader.values, writer.values);
      return (cursor) => readAvroMap(cursor, read);
    }
    if (reader.kind === 'enum' && writer.kind === 'enum' &&
      namedMatch(reader, writer)) {
      const known = new Set(reader.symbols);
      const symbols = writer.symbols.map((name) =>
        known.has(name) ? name : reader.defaultSymbol,
      );
      return (cursor) => {
        const symbol = symbols[cursor.readLong()];
        if (symbol === undefined) {
          throw new IcebergError('CORRUPT_DATA', 'Invalid Avro enum symbol');
        }
        return symbol;
      };
    }
    if (reader.kind === 'fixed' && writer.kind === 'fixed' &&
      reader.size === writer.size && namedMatch(reader, writer)) {
      return writer.read;
    }
    if (!('name' in reader) && !('name' in writer)) {
      const primitive = promote(reader, writer);
      if (primitive !== undefined) {
        return primitive;
      }
    }
    throw new IncompatibleSchema(reader, writer);
  }

  private record(reader: RecordLayout, writer: RecordLayout): ReadDatum {
    if (!namedMatch(reader, writer)) {
      throw new IncompatibleSchema(reader, writer);
    }
    const byName = new Set(writer.fields.map((field) => field.name));
    const nameToReader = new Map<string, RecordField>();
    const defaults = new Map<string, RecordField>();
    for (const field of reader.fields) {
      const source = [field.name, ...field.aliases].find((name) =>
        byName.has(name),
      );
      if (source === undefined) {
        if (field.initial === undefined) {
          throw new IncompatibleSchema(reader, writer);
        }
        defaults.set(field.name, field);
        continue;
      }
      if (nameToReader.has(source)) {
        throw new IncompatibleSchema(reader, writer);
      }
      nameToReader.set(source, field);
    }
    const operations = writer.fields.map((field) => {
      const selected = nameToReader.get(field.name);
      if (selected === undefined) {
        return (cursor: AvroCursor, _result: Record<string, unknown>) =>
          field.layout.skip(cursor);
      }
      const read = this.build(selected.layout, field.layout);
      return (cursor: AvroCursor, result: Record<string, unknown>) =>
        setAvroField(result, selected.name, read(cursor));
    });
    return (cursor) => {
      const values: Record<string, unknown> = {};
      for (const operation of operations) {
        operation(cursor, values);
      }
      const record = reader.create();
      for (const { name, layout } of reader.fields) {
        const initial = defaults.get(name)?.initial;
        const value = initial === undefined
          ? values[name]
          : layout.read(new AvroCursor(initial.bytes));
        setAvroField(record, name, value);
      }
      return record;
    };
  }
}

function promote(reader: Layout, writer: Layout): ReadDatum | undefined {
  if (reader.kind === writer.kind) {
    return writer.read;
  }
  switch (reader.kind) {
    case 'long':
      if (writer.kind === 'int') {
        return (cursor) => BigInt(cursor.int());
      }
      return;
    case 'float':
      if (writer.kind === 'int') {
        return (cursor) => Math.fround(cursor.int());
      }
      if (writer.kind === 'long') {
        return (cursor) => Math.fround(Number(cursor.long()));
      }
      return;
    case 'double':
      if (writer.kind === 'int' || writer.kind === 'float') {
        return writer.read;
      }
      if (writer.kind === 'long') {
        return (cursor) => Number(cursor.long());
      }
      return;
    case 'bytes':
      if (writer.kind === 'string') {
        return (cursor) => cursor.readBytes();
      }
      return;
    case 'string':
      if (writer.kind === 'bytes') {
        return (cursor) => cursor.readString();
      }
  }
}
