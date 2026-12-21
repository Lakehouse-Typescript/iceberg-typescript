import { isDeepStrictEqual } from 'node:util';
import { IcebergError } from '../../errors.js';
import { fieldDefaultKeys, readBinaryDefault } from './field-values.js';
import { geospatialType } from '../../geospatial/index.js';
import {
  isStoredValueExpression,
} from '../../expressions/stored-expression.js';
import { floatingFromInteger } from '../../values/floating.js';
import {
  canonicalTemporalLiteral,
  decimalValue,
  formatDecimal,
  isTemporalLiteralType,
  primitiveValue,
} from '../../values/index.js';
import { parseIcebergJson, stringifyIcebergJson } from '../json.js';
import { vectorParts } from './vector.js';
import {
  decimalParts, fixedSize, isIcebergPrimitive,
} from './schema.js';
import type { Field, IcebergType, Primitive, Schema } from '../types.js';
import { isArray, object } from './values.js';

export function wireDefault(
  type: IcebergType,
  value: unknown,
  expressionLiteral = false,
  legacyDefaults = false,
): unknown {
  if (value == null) {
    return value;
  }
  if (typeof type === 'string') {
    return wirePrimitiveDefault(
      type, value, expressionLiteral, legacyDefaults,
    );
  }
  switch (type.type) {
    case 'struct': {
      const record = object(value, 'struct default');
      return Object.fromEntries(
        type.fields
          .filter((field) => Object.hasOwn(record, String(field.id)))
          .map((field) => [
            field.id,
            wireDefault(
              field.type,
              record[String(field.id)],
              expressionLiteral,
              legacyDefaults,
            ),
          ]),
      );
    }
    case 'list':
      if (!isArray(value)) {
        throw new IcebergError('INVALID_ARGUMENT', 'Invalid list default');
      }
      return value.map((item) =>
        wireDefault(type.element, item, expressionLiteral, legacyDefaults),
      );
    case 'map': {
      const map = object(value, 'map default');
      if (!isArray(map.keys) || !isArray(map.values)) {
        throw new IcebergError('INVALID_ARGUMENT', 'Invalid map default');
      }
      return {
        keys: map.keys.map((item) =>
          wireDefault(type.key, item, expressionLiteral, legacyDefaults),
        ),
        values: map.values.map((item) =>
          wireDefault(type.value, item, expressionLiteral, legacyDefaults),
        ),
      };
    }
  }
}

function wirePrimitiveDefault(
  type: Primitive,
  value: unknown,
  expressionLiteral: boolean,
  legacyDefaults: boolean,
): unknown {
  if (type === 'uuid') {
    return primitiveValue(type, value);
  }
  if (type === 'float' || type === 'double') {
    if (
      legacyDefaults &&
      (value === 'NaN' || value === 'Infinity' || value === '-Infinity')
    ) {
      return value;
    }
    const numeric = typeof value === 'bigint'
      ? floatingFromInteger(type, value)
      : value;
    if (typeof numeric !== 'number' || !Number.isFinite(numeric)) {
      throw new IcebergError('INVALID_ARGUMENT', `Invalid ${type} default`);
    }
    // Keep whole-number defaults as floating-point JSON tokens for Java's
    // schema parser.
    const text = Object.is(numeric, -0) ? '-0.0' : String(numeric);
    return JSON.rawJSON(/^-?\d+$/.test(text) ? text + '.0' : text);
  }
  const decimal = type.startsWith('decimal(')
    ? decimalParts(type)
    : undefined;
  if (decimal) {
    return formatDecimal(decimalValue(type, value), decimal[1]);
  }
  const width = type.startsWith('fixed[') ? fixedSize(type) : undefined;
  if (type === 'binary' || width !== undefined) {
    const bytes = readBinaryDefault(value, width);
    return Buffer.from(
      bytes.buffer,
      bytes.byteOffset,
      bytes.byteLength,
    ).toString('hex');
  }
  if (isTemporalLiteralType(type)) {
    if (!expressionLiteral && typeof value !== 'string') {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        `Use an ISO string for the ${type} default`,
      );
    }
    return canonicalTemporalLiteral(type, value);
  }
  return value;
}

export function wireType(
  type: IcebergType,
  legacyDefaults = false,
): IcebergType {
  if (typeof type === 'string') {
    const vector = vectorParts(type);
    if (vector) {
      return `vector(${vector.element}, ${vector.dimension})`;
    }
    const decimal = type.startsWith('decimal(')
      ? decimalParts(type)
      : undefined;
    if (decimal) {
      return `decimal(${decimal[0]}, ${decimal[1]})`;
    }
    const width = type.startsWith('fixed[') ? fixedSize(type) : undefined;
    if (width !== undefined) {
      return `fixed[${width}]`;
    }
    const geo = type.startsWith('geo') ? geospatialType(type) : undefined;
    if (geo?.type === 'GEOMETRY') {
      return `geometry(${geo.crs})`;
    }
    if (geo?.type === 'GEOGRAPHY') {
      return `geography(${geo.crs}, ${geo.algorithm.toLowerCase()})`;
    }
    return type;
  }
  switch (type.type) {
    case 'struct':
      return {
        ...type,
        fields: type.fields.map((field) => wireField(field, legacyDefaults)),
      };
    case 'list':
      return { ...type, element: wireType(type.element, legacyDefaults) };
    case 'map':
      return {
        ...type,
        key: wireType(type.key, legacyDefaults),
        value: wireType(type.value, legacyDefaults),
      };
  }
}

function wireField(field: Field, legacyDefaults: boolean): Field {
  const result = { ...field, type: wireType(field.type, legacyDefaults) };
  for (const key of fieldDefaultKeys) {
    const value = field[key];
    if (value === null && !field.required) {
      delete result[key];
    } else if (key === 'write-default' && isStoredValueExpression(value)) {
      const declared = value['data-type'];
      result[key] =
        value.type === 'literal'
          ? {
              ...value,
              value: wireDefault(
                typeof declared === 'string' && isIcebergPrimitive(declared)
                  ? declared
                  : field.type,
                value.value,
              ),
            }
          : value;
    } else if (value !== undefined) {
      result[key] = wireDefault(field.type, value, false, legacyDefaults);
    }
  }
  return result;
}

export function wireSchema(schema: Schema, legacyDefaults = false): Schema {
  return {
    ...schema,
    fields: schema.fields.map((field) => wireField(field, legacyDefaults)),
  };
}

/**
 * Historical defaults can be carried forward while newly defined literals use
 * the spec encoding.
 */
export function validateNewSchemaDefaults(
  previous: ReadonlyMap<number, Field>,
  next: ReadonlyMap<number, Field>,
): void {
  for (const field of next.values()) {
    const old = previous.get(field.id);
    for (const key of fieldDefaultKeys) {
      const value = field[key];
      if (
        value == null ||
        isDeepStrictEqual(value, old?.[key]) ||
        isStoredValueExpression(value)
      ) {
        continue;
      }
      wireDefault(field.type, value);
    }
  }
}

export function schemaTypeDefinition(type: IcebergType): unknown {
  return parseIcebergJson(stringifyIcebergJson(wireType(type, true)));
}

export function schemaDefinition(schema: Schema): unknown {
  return wireSchemaDefinition(wireSchema(schema, true));
}

export function wireSchemaDefinition(schema: Schema): unknown {
  return parseIcebergJson(
    stringifyIcebergJson({
      ...schema,
      'schema-id': 0,
      'identifier-field-ids': (schema['identifier-field-ids'] ?? []).toSorted(
        (a, b) => a - b,
      ),
    }),
  );
}
