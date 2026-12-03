import { requiredValue } from '../../required-value.js';
import type { Row } from '../../rows/index.js';
import { IcebergError } from '../../errors.js';
import { compile, readAvroBlock } from '../container/index.js';
import type { AvroHeader, AvroRecordDecoder } from '../container/index.js';
import { avroNode, type AvroSchema } from '../schema/index.js';
import { WireCursor } from '../container/wire-cursor.js';
import type { AvroCachedText } from '../container/wire-cursor.js';
import { avroScalarPlan } from '../container/wire-read.js';
import type {
  AvroOutputColumn,
  AvroValueCursor,
} from '../container/wire-read.js';
import { LocalReadCache } from '../../io/local/read-cache.js';
import type { Schema } from '../../metadata/index.js';
import type { AvroReadProjection } from '../../io/read/projection.js';
import { valueBlock } from './value-block.js';
import type { RowBatch } from '../../rows/batches.js';
import { bytesPerMebibyte } from '../../units/bytes.js';

interface AvroIntegerColumns {
  readonly columns: readonly (Int32Array | BigInt64Array)[];
  readonly bytes: number;
}

interface AvroCachedBlock {
  readonly payload: Buffer;
  readonly integers?: AvroIntegerColumns;
  readonly text?: AvroCachedText;
}

// Reopened tables can share blocks after the local reader verifies the file
// identity.
export const avroLocalBlocks = new LocalReadCache<AvroCachedBlock>(
  8 * bytesPerMebibyte,
  (block) =>
    block.payload.buffer.byteLength +
    (block.integers?.bytes ?? 0) +
    (block.text?.bytes ?? 0),
);
const MAX_CACHED_INTEGER_BLOCK_BYTES = bytesPerMebibyte;

type AvroBlockReader = (
  count: number,
  load: () => Buffer,
  key?: string,
) => RowBatch;

export function planAvroBlockReader(
  header: AvroHeader,
  schema: Schema,
  options: AvroReadProjection,
  project: (row: unknown) => Row,
  cacheText: boolean,
  collectionItems: number,
): AvroBlockReader {
  const integers = intProjection(header.schema, schema, options);
  if (integers) {
    return (count, load, key) => integerBlock(integers, load, count, key);
  }
  const scalars = options.resolveSchema
    ? undefined
    : avroScalarPlan(header.schema, schema, cacheText);
  if (scalars) {
    return (count, load, key) =>
      valueBlock(scalars.output, count, (native) => {
        const payload = load();
        if (key === undefined) {
          return scalars.open(payload, count, native);
        }
        const cached = avroLocalBlocks.get(key)?.text;
        return scalars.open(payload, count, native, cached, (text) =>
          avroLocalBlocks.set(key, { payload, text }, { replaceIfFits: true }),
        );
      });
  }
  const decoder = projectedAvroDecoder(header, schema, options);
  return (count, load) => ({
    rowCount: count,
    [Symbol.iterator]() {
      return readAvroBlock(
        header, load, count, project, decoder, collectionItems,
      );
    },
  });
}

function projectedAvroDecoder(
  header: AvroHeader,
  schema: Schema,
  options: AvroReadProjection,
): AvroRecordDecoder | undefined {
  const writer = header.schema;
  if (
    options.resolveSchema ||
    typeof writer === 'string' ||
    Array.isArray(writer) ||
    writer.type !== 'record' ||
    !writer.fields?.length ||
    writer.fields.some((field) => field['field-id'] === undefined)
  ) {
    return;
  }
  const ids = new Set(
    schema.fields
      .filter((field) => field.type !== 'unknown')
      .map((field) => field.id),
  );
  const fields = writer.fields.filter(
    (field) => field['field-id'] !== undefined && ids.has(field['field-id']),
  );
  if (fields.length === writer.fields.length) {
    return;
  }
  try {
    const type = compile({ ...writer, fields });
    return { type, resolver: type.createResolver(header.type) };
  } catch {
    // A projected field may refer to a named type declared by a skipped field.
    return;
  }
}

interface IntProjection {
  readonly kinds: readonly ('int' | 'long')[];
  readonly output: readonly AvroOutputColumn[];
}

function intProjection(
  writerSchema: AvroSchema,
  schema: Schema,
  options: AvroReadProjection,
): IntProjection | undefined {
  if (
    options.resolveSchema ||
    typeof writerSchema === 'string' ||
    Array.isArray(writerSchema)
  ) {
    return;
  }
  const writer = writerSchema;
  if (writer.type !== 'record' || !writer.fields?.length) {
    return;
  }
  const input = new Map<number, number>();
  const kinds: ('int' | 'long')[] = [];
  for (const [index, field] of writer.fields.entries()) {
    const id = field['field-id'];
    const stored = avroNode(field.type);
    if (
      id === undefined ||
      input.has(id) ||
      Array.isArray(field.type) ||
      (stored.type !== 'int' && stored.type !== 'long') ||
      stored.logicalType !== undefined
    ) {
      return;
    }
    input.set(id, index);
    kinds.push(stored.type);
  }
  const output: AvroOutputColumn[] = [];
  for (const field of schema.fields) {
    const index = input.get(field.id);
    if (index === undefined || field.type !== kinds[index]) {
      return;
    }
    output.push({ name: field.name, position: index });
  }
  return { kinds, output };
}

function integerBlock(
  { kinds, output }: IntProjection,
  load: () => Buffer,
  count: number,
  key?: string,
): RowBatch {
  const mixed = kinds.includes('long');
  const width = kinds.length;
  function readWire(bytes: Buffer): AvroValueCursor {
    const cursor = new WireCursor(bytes);
    let rows = 0;
    function finish() {
      if (rows === count) {
        cursor.finish();
      }
    }
    if (!mixed) {
      const values = new Int32Array(width);
      return {
        values,
        finish,
        read() {
          for (let field = 0; field < width; field++) {
            values[field] = cursor.int();
          }
          rows++;
        },
      };
    }
    const values = new Array<number | bigint>(width);
    function read() {
      for (let field = 0; field < width; field++) {
        values[field] = kinds[field] === 'long' ? cursor.long() : cursor.int();
      }
      rows++;
    }
    return { values, read, finish };
  }
  if (key === undefined || !mixed || output.length === 0) {
    return valueBlock(output, count, () => readWire(load()), mixed);
  }
  const bytes = kinds.reduce(
    (total, kind) => total + 128 + count * (kind === 'long' ? 8 : 4),
    64,
  );
  if (bytes > MAX_CACHED_INTEGER_BLOCK_BYTES) {
    return valueBlock(output, count, () => readWire(load()), mixed);
  }
  const blockKey = key;
  function open(): AvroValueCursor {
    const payload = load();
    const cached = avroLocalBlocks.get(blockKey)?.integers;
    if (cached) {
      return cachedIntegerCursor(cached.columns, output);
    }

    const cursor = readWire(payload);
    const columns = kinds.map((kind) =>
      kind === 'long' ? new BigInt64Array(count) : new Int32Array(count),
    );
    let row = 0;
    return {
      values: cursor.values,
      read() {
        cursor.read();
        let field = 0;
        for (const column of columns) {
          const value = cursor.values[field++];
          if (column instanceof BigInt64Array && typeof value === 'bigint') {
            column[row] = value;
          } else if (
            column instanceof Int32Array &&
            typeof value === 'number'
          ) {
            column[row] = value;
          } else {
            throw new IcebergError(
              'CORRUPT_DATA',
              'Invalid value for Avro integer column',
            );
          }
        }
        row++;
      },
      finish() {
        // Keep the values only after the whole block and its framing have been
        // checked.
        cursor.finish();
        if (row === count) {
          avroLocalBlocks.set(blockKey, {
            payload,
            integers: { columns, bytes },
          });
        }
      },
    };
  }
  return valueBlock(output, count, open, mixed);
}

function cachedIntegerCursor(
  columns: AvroIntegerColumns['columns'],
  output: readonly AvroOutputColumn[],
): AvroValueCursor {
  const values = new Array<number | bigint | undefined>(columns.length);
  let row = 0;
  return {
    values,
    read() {
      let field = 0;
      for (const column of columns) {
        values[field++] = column[row];
      }
      row++;
    },
    rowReader() {
      if (output.length === 1) {
        const first = requiredValue(
          output[0],
          'first Avro projected output field',
        );
        const left = requiredValue(
          columns[first.position],
          'Avro source column for the first projected field',
        );
        return () => ({ [first.name]: left[row++] });
      }
      if (output.length === 2) {
        const first = requiredValue(
          output[0],
          'first of two Avro projected output fields',
        );
        const second = requiredValue(
          output[1],
          'second of two Avro projected output fields',
        );
        const left = requiredValue(
          columns[first.position],
          'Avro source column for the first projected field',
        );
        const right = requiredValue(
          columns[second.position],
          'Avro source column for the second projected field',
        );
        return () => ({ [first.name]: left[row], [second.name]: right[row++] });
      }
    },
    finish() {},
  };
}
