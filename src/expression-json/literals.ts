import { IcebergError } from '../errors.js';
import { isIcebergPrimitive, validateIcebergType } from '../metadata/schema.js';
import { array, isArray, isRecord, object } from '../metadata/values.js';
import type { IcebergType } from '../metadata/index.js';
import type { LiteralExpression } from '../predicate/types.js';

function literalType(value: unknown): IcebergType {
  if (typeof value === 'string' && !isIcebergPrimitive(value)) {
    throw new IcebergError(
      'INVALID_RESPONSE',
      `Unknown Iceberg primitive ${value}`,
    );
  }
  validateIcebergType(value);
  return value;
}

export function parseLiteral(raw: unknown): LiteralExpression {
  if (raw === undefined) {
    throw new IcebergError(
      'INVALID_RESPONSE',
      'Missing scan residual literal value',
    );
  }
  if (
    raw === null ||
    typeof raw !== 'object' ||
    isArray(raw) ||
    (isRecord(raw) && !Object.hasOwn(raw, 'type'))
  ) {
    return { type: 'literal', value: raw };
  }
  const literal = object(raw, 'scan residual literal');
  if (
    literal.type !== 'literal' ||
    !Object.hasOwn(literal, 'value') ||
    Object.keys(literal).some(
      (key) => !['type', 'value', 'data-type'].includes(key),
    )
  ) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      'Unsupported scan residual comparison value',
    );
  }
  const type = Object.hasOwn(literal, 'data-type')
    ? literalType(literal['data-type'])
    : undefined;
  return {
    type: 'literal',
    value: literal.value,
    ...(type === undefined ? {} : { 'data-type': type }),
  };
}

export function parseLiterals(raw: unknown): LiteralExpression[] {
  if (Array.isArray(raw)) {
    return raw.map(parseLiteral);
  }
  const group = object(raw, 'scan residual literals');
  if (
    group.type !== 'literals' ||
    Object.keys(group).some(
      (key) => !['type', 'values', 'data-type'].includes(key),
    )
  ) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      'Unsupported scan residual set',
    );
  }
  const type = literalType(group['data-type']);
  return array(group.values, 'scan residual values').map((value) => ({
    type: 'literal',
    value,
    'data-type': type,
  }));
}

function floatFromInteger(value: bigint): number {
  const magnitude = value < 0n ? -value : value;
  if (magnitude >= 1n << 128n) {
    return value < 0n ? -Infinity : Infinity;
  }
  const shift = BigInt(magnitude.toString(2).length - 24);
  if (shift <= 0n) {
    return Number(value);
  }
  // Round directly to the float significand to avoid rounding through a double
  // first.
  const significand = magnitude >> shift;
  const remainder = magnitude - (significand << shift);
  const halfway = 1n << (shift - 1n);
  const roundUp =
    remainder > halfway || (remainder === halfway && (significand & 1n) === 1n);
  const rounded = (significand + BigInt(roundUp)) << shift;
  return Math.fround(Number(value < 0n ? -rounded : rounded));
}

export function typedWireLiteral(
  literal: LiteralExpression,
): LiteralExpression {
  const type = literal['data-type'];
  return type === undefined
    ? literal
    : { ...literal, value: typedWireValue(type, literal.value) };
}

function typedWireValue(type: IcebergType, value: unknown): unknown {
  if (typeof type === 'string') {
    if (
      (type !== 'float' && type !== 'double') ||
      (typeof value !== 'bigint' && typeof value !== 'number')
    ) {
      return value;
    }
    let numeric: number;
    if (type === 'double') {
      numeric = Number(value);
    } else if (typeof value === 'bigint') {
      numeric = floatFromInteger(value);
    } else {
      numeric = Math.fround(value);
    }
    if (!Number.isFinite(numeric)) {
      throw new IcebergError(
        'INVALID_RESPONSE',
        `Iceberg ${type} expression literal is out of range`,
      );
    }
    return numeric;
  }
  if (value === null) {
    return null;
  }
  if (type.type === 'list') {
    return array(value, 'Iceberg list literal').map((item) =>
      typedWireValue(type.element, item),
    );
  }
  const record = object(value, 'Iceberg expression literal');
  if (type.type === 'struct') {
    return Object.fromEntries(
      type.fields
        .filter((field) => Object.hasOwn(record, String(field.id)))
        .map((field) => [
          field.id,
          typedWireValue(field.type, record[String(field.id)]),
        ]),
    );
  }
  return {
    keys: array(record.keys, 'Iceberg map literal keys').map((key) =>
      typedWireValue(type.key, key),
    ),
    values: array(record.values, 'Iceberg map literal values').map((item) =>
      typedWireValue(type.value, item),
    ),
  };
}
