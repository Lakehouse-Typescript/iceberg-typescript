import { rowTemplate } from '../rows/wide-row-factory.js';
import { IcebergError } from '../errors.js';
import { bindRecordSkip, bindRowReader } from './record-readers.js';
import type { AvroRecordSkip, AvroRowReader }
  from './record-readers.js';
import { avroNativeBatchReader } from './native-batches.js';
import type { AvroNativeBatchReader } from './native-batches.js';
import { branchType } from './schema.js';
import { decodeAvroBoolean, readInt, RootTextCapture, WireCursor }
  from './wire-cursor.js';
import type { AvroCachedText, Decoder } from './wire-cursor.js';
import type { NativeColumnPart } from '../rows/batches.js';
import type { AvroNode, AvroSchema } from './schema.js';
import { fixedSize } from '../metadata/schema.js';
import type { Field, IcebergType, Schema } from '../metadata/index.js';

export interface AvroScalarPlan {
  readonly output: readonly AvroOutputColumn[];
  open(
    payload: Buffer,
    count: number,
    native?: boolean,
    cached?: AvroCachedText,
    save?: (text: AvroCachedText) => void,
  ): AvroValueCursor;
}

export interface AvroOutputColumn {
  readonly name: string;
  readonly position: number;
}

export interface AvroValueCursor {
  readonly values: ArrayLike<unknown>;
  read(): void;
  rowReader?(): (() => Record<string, unknown>) | undefined;
  finish(): void;
  appendTo?(
    targets: readonly unknown[][],
    count: number,
    excluded?: Uint8Array,
  ): void;
  takeNativeColumns?(count: number): NativeColumnPart[] | undefined;
  select?(
    index: number,
    match: (value: unknown) => boolean,
  ): ((excluded: boolean) => boolean) | undefined;
}

const readLong: Decoder = (input) => input.long();
const skipLong: Decoder = (input) => input.skipLong();
const readBoolean: Decoder = (input) => decodeAvroBoolean(input.byte());
const readFloat: Decoder = (input) => input.float();
const skipFloat: Decoder = (input) => input.skip(4);
const readDouble: Decoder = (input) => input.double();
const skipDouble: Decoder = (input) => input.skip(8);
const readString: Decoder = (input) => input.text();
const readRootString: Decoder = (input) => input.rootText();
const readBytes: Decoder = (input) => input.binary(input.int());
const skipBytes: Decoder = (input) => input.skip(input.int());

function bindValue(
  source: AvroSchema,
  type?: IcebergType,
  required?: boolean,
): Decoder | undefined {
  if (Array.isArray(source)) {
    const nil = source.findIndex((branch) => branchType(branch) === 'null');
    if (source.length !== 2 || nil === -1 || required) {
      return;
    }
    const branch = source[1 - nil];
    if (branch === undefined) {
      return;
    }
    const read = bindValue(branch, type);
    if (!read) {
      return;
    }
    return (input) => {
      const index = input.int();
      if (index === nil) {
        return null;
      }
      if (index !== 1 - nil) {
        throw new IcebergError('CORRUPT_DATA', 'Invalid Avro union index');
      }
      return read(input);
    };
  }
  const stored = typeof source === 'string' ? { type: source } : source;
  if (stored.logicalType !== undefined) {
    return;
  }
  if (stored.type === 'record') {
    return bindRecordValue(stored, type);
  }
  const exact = (expected: IcebergType, read: Decoder): Decoder | undefined =>
    type === undefined || type === expected ? read : undefined;
  switch (stored.type) {
    case 'int':
      return exact('int', readInt);
    case 'long':
      return exact('long', type ? readLong : skipLong);
    case 'boolean':
      return exact('boolean', readBoolean);
    case 'float':
      return exact('float', type ? readFloat : skipFloat);
    case 'double':
      return exact('double', type ? readDouble : skipDouble);
    case 'string':
      return exact('string', type ? readString : skipBytes);
    case 'bytes':
      return exact('binary', type ? readBytes : skipBytes);
    case 'fixed':
      return bindFixed(stored.size, type);
  }
}

function bindFixed(
  length: number | undefined,
  type: IcebergType | undefined,
): Decoder | undefined {
  if (
    length === undefined ||
    (type !== undefined &&
      (typeof type !== 'string' || fixedSize(type) !== length))
  ) {
    return;
  }
  return type
    ? (input) => input.binary(length)
    : (input) => input.skip(length);
}

function bindRecordValue(
  stored: AvroNode,
  type: IcebergType | undefined,
): Decoder | undefined {
  if (
    type !== undefined &&
    (typeof type === 'string' || type.type !== 'struct')
  ) {
    return;
  }
  const fields = type?.fields ?? [];
  const plan = bindRecord(stored, fields);
  if (!plan) {
    return;
  }
  if (type === undefined) {
    return (input) => {
      for (const { read } of plan) {
        read(input);
      }
    };
  }
  const names = fields.map((field) => field.name);
  const [name, secondName] = names;
  const [first, second] = plan;
  if (
    names.length === 1 &&
    plan.length === 1 &&
    name !== undefined &&
    first?.index === 0
  ) {
    const { read } = first;
    return (input) => ({ [name]: read(input) });
  }
  if (
    names.length === 2 &&
    plan.length === 2 &&
    name !== undefined &&
    secondName !== undefined &&
    first &&
    second
  ) {
    if (first.index === 0 && second.index === 1) {
      return (input) => ({
        [name]: first.read(input),
        [secondName]: second.read(input),
      });
    }
    if (first.index === 1 && second.index === 0) {
      return (input) => {
        const last = first.read(input);
        return { [name]: second.read(input), [secondName]: last };
      };
    }
  }
  const template = rowTemplate(names);
  return (input) => {
    const result: Record<string, unknown> = { ...template };
    for (const { name, read } of plan) {
      const value = read(input);
      if (name !== undefined) {
        result[name] = value;
      }
    }
    return result;
  };
}

export interface RecordRead {
  index: number | undefined;
  name: string | undefined;
  read: Decoder;
}

function bindRecord(
  source: AvroNode,
  fields: readonly Field[],
): RecordRead[] | undefined {
  if (!source.fields) {
    return;
  }
  const wanted = new Map(
    fields.map((field, index) => [field.id, { field, index }]),
  );
  const found = new Set<number>();
  const result: RecordRead[] = [];
  for (const field of source.fields) {
    const id = field['field-id'];
    if (id === undefined || found.has(id)) {
      return;
    }
    found.add(id);
    const target = wanted.get(id);
    const read = bindValue(
      field.type,
      target?.field.type,
      target?.field.required,
    );
    if (!read) {
      return;
    }
    result.push({ index: target?.index, name: target?.field.name, read });
  }
  if (!fields.every((field) => found.has(field.id))) {
    return;
  }
  return result;
}

function columnTarget(targets: readonly unknown[][], index: number): unknown[] {
  const target = targets[index];
  if (target === undefined) {
    throw new IcebergError(
      'INTERNAL_ERROR',
      `Missing Avro output column ${index}`,
    );
  }
  return target;
}

export function avroScalarPlan(
  writer: AvroSchema,
  schema: Schema,
  cacheText = false,
): AvroScalarPlan | undefined {
  // The direct reader accepts only exact wire mappings. Promotions and other
  // encodings use the Avro resolver.
  if (
    typeof writer === 'string' ||
    Array.isArray(writer) ||
    writer.type !== 'record'
  ) {
    return;
  }
  const plan = bindRecord(writer, schema.fields);
  const skipped = bindRecord(writer, []);
  if (!plan || !skipped) {
    return;
  }
  const skipReaders: (AvroRecordSkip | undefined)[] = [];
  const skipFrom = (start: number): AvroRecordSkip =>
    (skipReaders[start] ??= bindRecordSkip(
      skipped.slice(start).map(({ read }) => read),
    ));
  const names = schema.fields.map((field) => field.name);
  const prepareRowReader = names.length > 4 && plan.length <= 64;
  const rootStrings =
    cacheText && prepareRowReader
      ? plan.filter(({ read }) => read === readString).length
      : 0;
  let nativeReader: AvroNativeBatchReader | null | undefined;
  const readers: AvroScalarReaders = {
    plan,
    skipped,
    skipFrom,
    rootStrings,
    width: names.length,
    rowReader: prepareRowReader
      ? lazyAvroRowReader(names, plan, rootStrings)
      : undefined,
    appenders: names.length > 4 ? avroColumnAppenders(plan) : undefined,
  };
  return {
    output: names.map((name, position) => ({ name, position })),
    open(payload, count, native, cached, save) {
      const cursor = new WireCursor(payload, cached);
      const readNative = native
        ? (nativeReader ??= avroNativeBatchReader(writer, schema, plan) ?? null)
        : undefined;
      return openScalarCursor(
        cursor, payload, count, readers, readNative, cached, save,
      );
    },
  };
}

type AvroColumnAppender =
  (source: WireCursor, targets: readonly unknown[][]) => void;

interface AvroScalarReaders {
  plan: readonly RecordRead[];
  skipped: readonly RecordRead[];
  skipFrom(start: number): AvroRecordSkip;
  width: number;
  rootStrings: number;
  rowReader: (() => AvroRowReader | undefined) | undefined;
  appenders: readonly AvroColumnAppender[] | undefined;
}

function avroColumnAppenders(
  plan: readonly RecordRead[],
): AvroColumnAppender[] {
  const appenders: AvroColumnAppender[] = [];
  for (let field = 0;;) {
    const entry = plan[field++];
    if (!entry) {
      break;
    }
    const { index, read } = entry;
    if (read === readInt && index !== undefined) {
      const indexes = [index];
      for (
        let next = plan[field];
        next?.read === readInt && next.index !== undefined;
        next = plan[++field]
      ) {
        indexes.push(next.index);
      }
      appenders.push((source, targets) => {
        for (const index of indexes) {
          columnTarget(targets, index).push(source.int());
        }
      });
    } else {
      appenders.push((source, targets) => {
        const value = read(source);
        if (index !== undefined) {
          columnTarget(targets, index).push(value);
        }
      });
    }
  }
  return appenders;
}

function lazyAvroRowReader(
  names: readonly string[],
  plan: readonly RecordRead[],
  rootStrings: number,
): () => AvroRowReader | undefined {
  let checked = false;
  let materialize: AvroRowReader | undefined;
  return () => {
    if (!checked) {
      checked = true;
      const readers =
        rootStrings > 0
          ? plan.map(({ index, read }) => ({
              index,
              read: read === readString ? readRootString : read,
            }))
          : plan;
      materialize = bindRowReader(names, readers);
    }
    return materialize;
  };
}

function openScalarCursor(
  cursor: WireCursor,
  payload: Buffer,
  count: number,
  readers: AvroScalarReaders,
  readNative: AvroNativeBatchReader | null | undefined,
  cached: AvroCachedText | undefined,
  save: ((text: AvroCachedText) => void) | undefined,
): AvroValueCursor {
  const { plan, skipFrom, rootStrings, rowReader } = readers;
  const values = new Array<unknown>(readers.width);
  let rows = 0;
  return {
    values,
    ...(rowReader && {
      rowReader() {
        const read = rowReader();
        if (read) {
          const slots = rootStrings * count;
          if (save && !cached && slots > 0 && slots <= 32_768) {
            cursor.textCapture = new RootTextCapture(slots, payload.length);
          }
          return () => {
            const row = read(cursor);
            rows++;
            return row;
          };
        }
      },
    }),
    read() {
      for (const { index, read } of plan) {
        const value = read(cursor);
        if (index !== undefined) {
          values[index] = value;
        }
      }
      rows++;
    },
    appendTo(targets, count, excluded) {
      appendAvroRows(cursor, readers, targets, count, excluded);
      rows += count;
    },
    ...(readNative && {
      takeNativeColumns(length: number) {
        const output = readNative(cursor, payload, length);
        if (output) {
          rows += length;
        }
        return output;
      },
    }),
    select(index, match) {
      const position = plan.findIndex((field) => field.index === index);
      const selected = plan[position];
      if (!selected) {
        return;
      }
      const prefix = plan.slice(0, position);
      const suffix = plan.slice(position + 1);
      const skipAll = skipFrom(0);
      const skipSuffix = skipFrom(position + 1);
      function read(fields: readonly RecordRead[]): void {
        for (const { index, read } of fields) {
          const value = read(cursor);
          if (index !== undefined) {
            values[index] = value;
          }
        }
      }
      return (excluded) => {
        rows++;
        if (excluded) {
          skipAll(cursor);
          return false;
        }
        if (prefix.length) {
          read(prefix);
        }
        const value = selected.read(cursor);
        if (!match(value)) {
          skipSuffix(cursor);
          return false;
        }
        values[index] = value;
        if (suffix.length) {
          read(suffix);
        }
        return true;
      };
    },
    finish() {
      if (rows !== count) {
        return;
      }
      cursor.finish();
      const text = cursor.textCapture?.finish();
      if (text) {
        save?.(text);
      }
    },
  };
}

function appendAvroRows(
  cursor: WireCursor,
  { plan, skipped, appenders }: AvroScalarReaders,
  targets: readonly unknown[][],
  count: number,
  excluded?: Uint8Array,
): void {
  if (appenders) {
    for (let row = 0; row < count; row++) {
      if (excluded?.[row]) {
        for (const { read } of skipped) {
          read(cursor);
        }
      } else {
        for (const append of appenders) {
          append(cursor, targets);
        }
      }
    }
  } else {
    for (let row = 0; row < count; row++) {
      for (const { index, read } of excluded?.[row] ? skipped : plan) {
        const value = read(cursor);
        if (index !== undefined) {
          columnTarget(targets, index).push(value);
        }
      }
    }
  }
}
