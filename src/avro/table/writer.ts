import type { Row } from '../../rows/index.js';
import type { IcebergType, Field, Schema, SchemaInput }
  from '../../metadata/index.js';
import { cloneSchema, decimalParts } from '../../metadata/schema/schema.js';
import type { AvroNonUnionSchema } from '../schema/index.js';
import { fileFields, fileValue } from '../../values/file-value.js';
import { mapWriteEntries } from '../../values/map-write.js';
import {
  isArray, isRecord, nullPrototypeRecord, object, positiveLongProperty,
} from '../../metadata/schema/values.js';
import { IcebergError } from '../../errors.js';
import {
  signedBytes,
  decimalByteWidth,
  uuidBytes,
  decimalValue,
} from '../../values/conversion.js';
import { primitiveValueForWrite } from '../../values/primitive.js';
import { isVectorType } from '../../metadata/schema/vector.js';
import { vectorValue } from '../../values/vector.js';
import { jsonDefault } from '../../metadata/schema/field-values.js';
import { variantForWrite } from '../../variant/decode.js';
import type { AvroCodec } from '../container/index.js';
import { avroChunkEncoder, avroWriteCompression } from '../container/index.js';
import { avroFieldNames } from '../records/schema.js';
import { avroType as tableSchemaType } from './schema.js';
import {
  AvroCollectionBudget,
  maxAvroCollectionItems,
} from '../records/datum.js';
import { readLimit } from '../../io/read/limits.js';

export interface AvroWriteOptions {
  /** Maximum array items and map entries across one record. */
  maxCollectionItems?: number;
}

export interface AvroEncodeRowsOptions extends AvroWriteOptions {
  codec?: AvroCodec;
  level?: number;
}

export function avroType(
  type: IcebergType,
  id: number,
  name?: string,
): AvroNonUnionSchema {
  return tableSchemaType(type, id, name, encodeAvroDefault);
}

function encodeAvroDefault(field: Field): { value: unknown } | undefined {
  if (field['write-default'] == null) {
    return;
  }
  const value = jsonDefault(
    field.type, field['write-default'], 'write-default',
  );
  if (value !== null || field.required) {
    const encoded = encodeValue(field.type, value, field.required, field.name);
    return { value: avroDefault(encoded) };
  }
}

function avroDefault(value: unknown): unknown {
  if (value instanceof Uint8Array) {
    return Buffer.from(value).toString('latin1');
  }
  if (isArray(value)) {
    return value.map(avroDefault);
  }
  if (isRecord(value)) {
    return Object.fromEntries(
      Object.entries(value).map(([key, item]) => [key, avroDefault(item)]),
    );
  }
  if (typeof value === 'number' && !Number.isFinite(value)) {
    return String(value);
  }
  return value;
}

interface RowEncoding {
  budget: AvroCollectionBudget;
  records: WeakMap<Field[], {
    names: Set<string>;
    columns: { field: Field; name: string }[];
  }>;
}

function encodeValue(
  type: IcebergType,
  value: unknown,
  required: boolean,
  context: string,
  state?: RowEncoding,
): unknown {
  if (value == null) {
    if (required) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        `Missing required value for ${context}`,
      );
    }
    return null;
  }
  if (typeof type !== 'string') {
    switch (type.type) {
      case 'struct':
        return encodeRecord(type.fields, value, state);
      case 'list':
        if (!isArray(value)) {
          throw new IcebergError(
            'INVALID_ARGUMENT',
            `Expected a list for ${context}`,
          );
        }
        state?.budget.take(value.length);
        return Array.from(value, (item) =>
          encodeValue(
            type.element,
            item,
            type['element-required'],
            'list element',
            state,
          ),
        );
      case 'map': {
        const entries = mapEntries(value, type.key, context, state?.budget);
        return Array.from(entries, ([key, item]) => ({
          key: encodeValue(type.key, key, true, 'map key', state),
          value: encodeValue(
            type.value,
            item,
            type['value-required'],
            'map value',
            state,
          ),
        }));
      }
    }
  }
  if (type === 'variant') {
    const variant = variantForWrite(value);
    return {
      metadata: Buffer.from(variant.metadata),
      value: Buffer.from(variant.value),
    };
  }
  if (type === 'file') {
    return encodeRecord(fileFields(0), fileValue(value), state);
  }
  if (isVectorType(type)) {
    const vector = vectorValue(type, value);
    state?.budget.take(vector.length);
    return vector;
  }
  const canonical = primitiveValueForWrite(type, value);
  if (type === 'uuid') {
    return uuidBytes(canonical);
  }
  const decimal = decimalParts(type);
  if (decimal) {
    return signedBytes(
      decimalValue(type, canonical),
      decimalByteWidth(decimal[0]),
    );
  }
  return canonical instanceof Uint8Array ? Buffer.from(canonical) : canonical;
}

function* mapEntries(
  value: unknown,
  keyType: IcebergType,
  context: string,
  budget?: AvroCollectionBudget,
): Iterable<readonly [unknown, unknown], unknown, unknown> {
  const entries = mapWriteEntries(value, keyType);
  if (entries) {
    if (entries instanceof Map) {
      budget?.take(entries.size);
      yield* entries.entries();
    } else {
      budget?.take(entries.length);
      yield* entries;
    }
    return;
  }
  throw new IcebergError(
    'INVALID_ARGUMENT', `Expected a Map or key/value pairs for ${context}`,
  );
}

function encodeRecord(
  fields: Field[],
  value: unknown,
  state?: RowEncoding,
): Row {
  const source = object(value, 'row');
  let plan = state?.records.get(fields);
  if (!plan) {
    plan = {
      names: new Set(fields.map((field) => field.name)),
      columns: avroFieldNames(fields, (field) => field.id),
    };
    state?.records.set(fields, plan);
  }
  for (const key of Object.keys(source)) {
    if (!plan.names.has(key)) {
      throw new IcebergError('INVALID_ARGUMENT', `Unknown field ${key}`);
    }
  }
  const row = nullPrototypeRecord<unknown>();
  for (const { field, name } of plan.columns) {
    row[name] = encodeValue(
      field.type,
      Object.hasOwn(source, field.name)
        ? source[field.name]
        : jsonDefault(field.type, field['write-default'], 'write-default'),
      field.required,
      field.name,
      state,
    );
  }
  return row;
}

function* encodeRecords(
  schema: Schema,
  rows: Iterable<unknown, unknown, unknown>,
  collectionItems: number,
): Generator<Row, void, unknown> {
  // Field names and collisions depend on the schema, not the row values.
  const state: RowEncoding = {
    records: new WeakMap(),
    budget: new AvroCollectionBudget(collectionItems),
  };
  for (const row of rows) {
    state.budget.items = 0;
    yield encodeRecord(schema.fields, row, state);
  }
}

export function avroWriteCollectionLimit(
  properties: Readonly<Record<string, string>> | undefined,
): number {
  const key = 'write.avro.max-collection-items';
  const value = properties?.[key];
  return value === undefined
    ? maxAvroCollectionItems
    : Number(positiveLongProperty(value, key, BigInt(Number.MAX_SAFE_INTEGER)));
}

export function encodeRows(
  schema: SchemaInput,
  rows: Iterable<unknown, unknown, unknown>,
  options: AvroEncodeRowsOptions = {},
): Buffer {
  const { codec = 'deflate', level } = options;
  const collectionItems = readLimit(
    options.maxCollectionItems, maxAvroCollectionItems, 'maxCollectionItems',
  );
  const encoder = tableRowEncoder(
    cloneSchema(schema), codec, level, collectionItems,
  );
  return Buffer.concat([...encoder.header, ...encoder.append(rows)]);
}

export function avroRowEncoder(
  schema: Schema,
  properties: Readonly<Record<string, string>>,
) {
  const [codec, level] = avroWriteCompression(properties, 'write.avro');
  return tableRowEncoder(
    schema, codec, level, avroWriteCollectionLimit(properties),
  );
}

function tableRowEncoder(
  schema: Schema,
  codec: AvroCodec,
  level: number | undefined,
  collectionItems: number,
) {
  const encoder = avroChunkEncoder(
    avroType(schema, schema['schema-id'], 'table'),
    {},
    codec,
    level,
    { completeRecords: true, collectionItems },
  );
  return {
    header: encoder.header,
    append(
      rows: Iterable<unknown, unknown, unknown>,
    ): Iterable<Buffer, void, unknown> {
      return encoder.blocks(encodeRecords(schema, rows, collectionItems));
    },
  };
}

export function encodeTableAvro(
  schema: Schema,
  rows: Iterable<unknown, unknown, unknown>,
  properties: Readonly<Record<string, string>> = {},
  deleteFile = false,
): Buffer {
  const prefix =
    deleteFile &&
    properties['write.delete.avro.compression-codec'] !== undefined
      ? 'write.delete.avro'
      : 'write.avro';
  const [codec, level] = avroWriteCompression(properties, prefix);
  const encoder = tableRowEncoder(
    schema, codec, level, avroWriteCollectionLimit(properties),
  );
  return Buffer.concat([...encoder.header, ...encoder.append(rows)]);
}
