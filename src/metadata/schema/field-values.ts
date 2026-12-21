import { IcebergError } from '../../errors.js';
import { geospatialType } from '../../geospatial/index.js';
import {
  decimalParts,
  fixedSize,
  indexSchema,
  sameIcebergType,
  schemaFor,
  validateIcebergType,
} from './schema.js';
import { isArray, object, stringValues } from './values.js';
import type {
  Field, FormatVersion, IcebergType, Primitive, Schema, TableMetadata,
} from '../index.js';
import type { ReadProjection } from '../../io/read/projection.js';
import type { Row } from '../../rows/index.js';
import { allowsPrimitivePromotion } from '../../values/conversion.js';
import { equalKey } from '../../values/equality-key.js';
import { floatingFromInteger } from '../../values/floating.js';
import { mapValue, type MapEntry } from '../../values/map.js';
import { primitiveValue } from '../../values/primitive.js';
import { isVectorType, vectorParts } from './vector.js';
import { vectorValue } from '../../values/vector.js';
import { dateToTimestamp, parseDate } from '../../values/temporal.js';
import {
  isStoredValueExpression,
  validateStoredValue,
} from '../../expressions/stored-expression.js';

const v3Types = new Set([
  'unknown',
  'variant',
  'timestamp_ns',
  'timestamptz_ns',
]);
export const fieldDefaultKeys = stringValues(
  'initial-default', 'write-default',
);
type EvaluateWriteDefault = (
  expression: Record<string, unknown>,
  target: IcebergType,
) => unknown;

export function validateSchemaVersion(
  schema: Schema,
  version: FormatVersion,
  fields: Iterable<Field, unknown, unknown> = indexSchema(schema).values(),
): void {
  if (version === 4 && schema['identifier-field-ids'] !== undefined) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      'Iceberg v4 schemas must use primary-key constraints instead of ' +
        'identifier-field-ids',
    );
  }
  for (const field of fields) {
    const { type } = field;
    if (typeof type === 'string' && vectorParts(type) && version < 4) {
      throw new IcebergError(
        'UNSUPPORTED_FEATURE', 'Vectors require format version 4',
      );
    }
    if (type === 'file' && version < 4) {
      throw new IcebergError(
        'UNSUPPORTED_FEATURE',
        'The file type requires Iceberg format version 4',
      );
    }
    if (
      version < 3 &&
      (field['initial-default'] !== undefined ||
        field['write-default'] !== undefined ||
        (typeof type === 'string' &&
          (v3Types.has(type) || (type[0] === 'g' && geospatialType(type)))))
    ) {
      throw new IcebergError(
        'UNSUPPORTED_FEATURE',
        `Field ${field.name} requires format version 3`,
      );
    }
    for (const key of fieldDefaultKeys) {
      const value = field[key];
      if (value !== undefined) {
        validateFieldDefault(field, key, value, version);
      }
    }
  }
}

export function validateWriteTypes(
  schema: Schema,
  version: FormatVersion,
  fields?: Iterable<Field, unknown, unknown>,
): void {
  if (version > 2) {
    return;
  }
  for (const { name, type } of fields ?? indexSchema(schema).values()) {
    const decimal = typeof type === 'string' ? decimalParts(type) : undefined;
    if (decimal && decimal[1] < 0) {
      throw new IcebergError(
        'UNSUPPORTED_FEATURE',
        `Cannot write negative-scale Iceberg decimal ${type} in ${name}`,
      );
    }
  }
}

export function validateLegacyWriteSchemas(table: TableMetadata): void {
  const version = table['format-version'];
  if (version <= 2) {
    for (const schema of table.schemas ?? [schemaFor(table)]) {
      validateSchemaVersion(schema, version);
    }
  }
}

type FieldDefault = (typeof fieldDefaultKeys)[number];
type DefaultMode = FieldDefault | 'expression literal';

function acceptsOnlyNullDefault(type: Primitive): boolean {
  return vectorParts(type) !== undefined ||
    type === 'file' || type === 'unknown' || type === 'variant' ||
    geospatialType(type) !== undefined;
}

function validateFieldDefault(
  field: Field,
  key: FieldDefault,
  value: unknown,
  version: FormatVersion,
): void {
  const { type } = field;
  const expression = isStoredValueExpression(value);
  if (expression) {
    if (key === 'initial-default') {
      throw new IcebergError(
        'INVALID_METADATA',
        'An initial-default must be a literal value',
      );
    }
    if (version < 4) {
      throw new IcebergError(
        'UNSUPPORTED_FEATURE',
        'Write-default expressions require Iceberg format version 4',
      );
    }
    validateStoredValue(value);
  }
  const stored =
    expression && value.type === 'literal' ? value.value : value;
  if (typeof type === 'string' && vectorParts(type) && stored !== null) {
    throw new IcebergError(
      'INVALID_METADATA', 'Vectors only support null defaults',
    );
  }
  if (field.required && stored === null) {
    throw new IcebergError(
      'INVALID_METADATA',
      `Required field ${field.name} cannot have a null default`,
    );
  }
  if (
    expression &&
    stored !== null &&
    typeof type === 'string' &&
    acceptsOnlyNullDefault(type)
  ) {
    throw new IcebergError(
      'INVALID_METADATA',
      type + ' only supports a null write-default',
    );
  }
  if (
    !(expression && value.type === 'apply') &&
    stored !== null &&
    typeof type !== 'string' &&
    type.type === 'struct' &&
    Object.keys(object(stored, 'struct default')).length > 0
  ) {
    throw new IcebergError(
      'INVALID_METADATA',
      `Struct default for ${field.name} must be empty`,
    );
  }
  jsonDefault(type, value, key, true);
}

export function readBinaryDefault(value: unknown, width?: number): Uint8Array {
  let bytes: Uint8Array;
  if (typeof value === 'string') {
    if (!/^(?:[a-f0-9]{2})*$/i.test(value)) {
      throw new IcebergError('INVALID_METADATA', 'Invalid hex default');
    }
    bytes = Buffer.from(value, 'hex');
  } else if (value instanceof Uint8Array) {
    bytes = value;
  } else {
    // Older writers persisted typed arrays as objects keyed by byte index.
    const record = object(value, 'binary default');
    const prototype: unknown = Object.getPrototypeOf(record);
    if (prototype !== Object.prototype && prototype !== null) {
      throw new IcebergError('INVALID_METADATA', 'Expected bytes');
    }
    const keys = Object.keys(record);
    bytes = new Uint8Array(keys.length);
    for (const [index, key] of keys.entries()) {
      const byte = record[key];
      if (
        key !== String(index) ||
        typeof byte !== 'number' ||
        (byte & 255) !== byte
      ) {
        throw new IcebergError('INVALID_METADATA', 'Expected bytes');
      }
      bytes[index] = byte;
    }
  }
  if (width !== undefined && bytes.length !== width) {
    throw new IcebergError(
      'INVALID_METADATA',
      `Expected ${width} bytes for fixed[${width}]`,
    );
  }
  return bytes;
}

export function jsonDefault(
  type: IcebergType,
  value: unknown,
  mode: DefaultMode = 'initial-default',
  validating = false,
  evaluate?: EvaluateWriteDefault,
): unknown {
  if (value == null) {
    return null;
  }
  if (mode === 'write-default' && isStoredValueExpression(value)) {
    return readDefaultExpression(type, value, validating, evaluate);
  }
  if (typeof type === 'string') {
    return readPrimitiveDefault(type, value, mode);
  }
  switch (type.type) {
    case 'struct': {
      const fields = object(value, 'struct default');
      return Object.fromEntries(
        type.fields.map((field) => {
          const id = String(field.id);
          let current: unknown;
          if (Object.hasOwn(fields, id)) {
            current = fields[id];
          } else if (mode === 'expression literal') {
            current = null;
          } else {
            current = field[mode];
          }
          const result = jsonDefault(
            field.type,
            current,
            mode,
            validating,
            evaluate,
          );
          if (result == null && field.required) {
            throw new IcebergError(
              'INVALID_METADATA',
              `Required field ${field.name} needs a non-null ${mode
                } in a struct default`,
            );
          }
          return [field.name, result];
        }),
      );
    }
    case 'list':
      if (!isArray(value)) {
        throw new IcebergError('INVALID_METADATA', 'Invalid list default');
      }
      return Array.from({ length: value.length }, (_, i) => {
        const element = jsonDefault(
          type.element,
          value[i],
          mode,
          validating,
          evaluate,
        );
        if (element === null && type['element-required']) {
          throw new IcebergError(
            'INVALID_METADATA',
            `Required list element needs a non-null ${mode}`,
          );
        }
        return element;
      });
    case 'map': {
      const map = object(value, 'map default');
      const { keys, values } = map;
      if (!isArray(keys) || !isArray(values) || keys.length !== values.length) {
        throw new IcebergError('INVALID_METADATA', 'Invalid map default');
      }
      const seen = new Set<string>();
      return mapValue(
        Array.from({ length: keys.length }, (_, i): MapEntry => {
          const key = jsonDefault(
            type.key,
            keys[i],
            mode,
            validating,
            evaluate,
          );
          if (key === null) {
            throw new IcebergError(
              'INVALID_METADATA',
              `Required map key needs a non-null ${mode}`,
            );
          }
          const identity = equalKey([key]);
          if (seen.has(identity)) {
            throw new IcebergError(
              'INVALID_METADATA', 'Duplicate map default key',
            );
          }
          seen.add(identity);
          const item = jsonDefault(
            type.value,
            values[i],
            mode,
            validating,
            evaluate,
          );
          if (item === null && type['value-required']) {
            throw new IcebergError(
              'INVALID_METADATA',
              `Required map value needs a non-null ${mode}`,
            );
          }
          return [key, item];
        }),
      );
    }
  }
}

function readDefaultExpression(
  type: IcebergType,
  value: Record<string, unknown>,
  validating: boolean,
  evaluate?: EvaluateWriteDefault,
): unknown {
  if (value.type === 'apply') {
    if (validating) {
      return value;
    }
    if (evaluate) {
      return evaluate(value, type);
    }
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      'Write-default function evaluation is unavailable',
    );
  }
  if (value.type === 'reference') {
    throw new IcebergError(
      'INVALID_METADATA',
      'Write-default expressions cannot reference fields',
    );
  }
  const declared = value['data-type'];
  if (declared === undefined) {
    return jsonDefault(
      type, value.value, 'write-default', validating, evaluate,
    );
  }
  validateIcebergType(declared);
  if (sameIcebergType(declared, type)) {
    return jsonDefault(
      type, value.value, 'write-default', validating, evaluate,
    );
  }
  const promote = defaultPromotion(declared, type);
  return promote(
    jsonDefault(declared, value.value, 'write-default', validating, evaluate),
  );
}

function readPrimitiveDefault(
  type: Primitive,
  value: unknown,
  mode: DefaultMode,
): unknown {
  if (isVectorType(type)) {
    if (mode === 'expression literal') {
      return vectorValue(type, value);
    }
    throw new IcebergError(
      'INVALID_METADATA', 'Vectors only support null defaults',
    );
  }
  if (acceptsOnlyNullDefault(type)) {
    throw new IcebergError(
      'INVALID_METADATA',
      `${type} only supports a null ${mode}`,
    );
  }
  const width = type.startsWith('fixed[') ? fixedSize(type) : undefined;
  if (type === 'binary' || width !== undefined) {
    return readBinaryDefault(value, width);
  }
  if (type === 'float' || type === 'double') {
    if (typeof value === 'bigint') {
      return floatingFromInteger(type, value);
    }
    if (typeof value === 'string') {
      if (!['NaN', 'Infinity', '-Infinity', '+Infinity'].includes(value)) {
        throw new IcebergError(
          'INVALID_METADATA',
          'Invalid floating point default',
        );
      }
      return Number(value);
    }
  }
  return primitiveValue(type, value);
}

export function defaultPromotion(
  source: IcebergType,
  target: IcebergType,
): (value: unknown) => unknown {
  if (sameIcebergType(source, target) || source === 'unknown') {
    return (value) => value;
  }
  if (
    typeof source !== 'string' ||
    typeof target !== 'string' ||
    !allowsPrimitivePromotion(source, target, 4)
  ) {
    throw new IcebergError(
      'INVALID_METADATA',
      'Write-default expression type is incompatible with its field',
    );
  }
  if (
    source === 'date' &&
    (target === 'timestamp' || target === 'timestamp_ns')
  ) {
    return (value) =>
      value == null ? null : dateToTimestamp(parseDate(value), target);
  }
  return (value) => (value == null ? null : primitiveValue(target, value));
}

export function missingValue(
  field: Field,
  options: Pick<ReadProjection, 'identity'>,
): unknown {
  if (typeof field.type === 'string' && options.identity?.has(field.id)) {
    const value = options.identity.get(field.id);
    return value == null ? null : primitiveValue(field.type, value);
  }
  return jsonDefault(field.type, field['initial-default']);
}

export function valueForWrite(
  row: Row,
  path: readonly Field[],
): unknown {
  let value: unknown = row;
  for (const field of path) {
    if (value == null) {
      return null;
    }
    const record = object(value, `struct containing ${field.name}`);
    value = Object.hasOwn(record, field.name)
      ? record[field.name]
      : jsonDefault(field.type, field['write-default'], 'write-default');
  }
  return value;
}
