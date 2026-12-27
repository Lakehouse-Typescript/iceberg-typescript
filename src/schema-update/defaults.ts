import { IcebergError } from '../errors.js';
import type { IcebergType, Schema } from '../metadata/index.js';
import { indexSchema } from '../metadata/schema/schema.js';
import { array, object } from '../metadata/schema/values.js';
import { isStoredValueExpression } from '../expressions/stored-expression.js';
import {
  canonicalTemporalLiteral, dateToTimestamp, parseDate,
} from '../values/index.js';
import { floatingFromInteger } from '../values/floating.js';
import { fieldLookup } from './locate.js';

export function widenRetainedFloatDefaults(
  before: Schema, after: Schema,
): void {
  const original = indexSchema(before);
  for (const field of indexSchema(after).values()) {
    const previous = original.get(field.id);
    if (previous?.type !== 'float' || field.type !== 'double') {
      continue;
    }
    const value = field['initial-default'];
    if (
      (typeof value === 'number' &&
        Object.is(value, previous['initial-default'])) ||
      (typeof value === 'bigint' && value === previous['initial-default'])
    ) {
      field['initial-default'] = typeof value === 'bigint'
        ? floatingFromInteger('float', value)
        : Math.fround(value);
    }
  }
}

export function rekeyDefault(
  before: IcebergType,
  after: IcebergType,
  value: unknown,
  byName?: { caseSensitive: boolean },
): unknown {
  if (isStoredValueExpression(value)) {
    if (
      value.type !== 'literal' ||
      typeof before === 'string' ||
      typeof after === 'string'
    ) {
      return value;
    }
    return {
      ...value,
      value: rekeyDefault(before, after, value.value, byName),
      ...(value['data-type'] !== undefined && { 'data-type': after }),
    };
  }
  if (
    value != null &&
    before === 'date' &&
    (after === 'timestamp' || after === 'timestamp_ns')
  ) {
    return canonicalTemporalLiteral(
      after,
      dateToTimestamp(parseDate(value), after),
    );
  }
  if (before === 'float' && after === 'double' && typeof value === 'number') {
    return Math.fround(value);
  }
  if (
    value == null ||
    typeof before === 'string' ||
    typeof after === 'string'
  ) {
    return value;
  }
  if (before.type === 'struct' && after.type === 'struct') {
    const row = object(value, 'struct default');
    const findField = byName && fieldLookup(after.fields, byName.caseSensitive);
    const fields = before.fields.flatMap((field, fieldIndex) => {
      const target = findField
        ? findField(field.name)
        : after.fields[fieldIndex];
      return target && Object.hasOwn(row, field.id)
        ? [
            [
              target.id,
              rekeyDefault(field.type, target.type, row[field.id], byName),
            ],
          ]
        : [];
    });
    return Object.fromEntries(fields);
  }
  if (before.type === 'list' && after.type === 'list') {
    return array(value, 'list default').map((item) =>
      rekeyDefault(before.element, after.element, item, byName),
    );
  }
  if (before.type === 'map' && after.type === 'map') {
    const map = object(value, 'map default');
    return {
      keys: array(map.keys, 'map default keys').map((key) =>
        rekeyDefault(before.key, after.key, key, byName),
      ),
      values: array(map.values, 'map default values').map((item) =>
        rekeyDefault(before.value, after.value, item, byName),
      ),
    };
  }
  throw new IcebergError('INVALID_METADATA', 'Invalid complex column default');
}
