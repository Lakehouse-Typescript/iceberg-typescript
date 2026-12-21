import { IcebergError } from '../../errors.js';
import { decimalParts, sameIcebergType } from '../../metadata/schema/schema.js';
import type { IcebergType, Primitive } from '../../metadata/index.js';
import { INT_MAX, INT_MIN } from '../../metadata/schema/values.js';
import { dateToTimestamp, int32, primitiveValue } from '../../values/index.js';
import type { Row } from '../../rows/index.js';
import type { BoundValue } from './types.js';
import { isVectorType } from '../../metadata/schema/vector.js';
import { vectorValue } from '../../values/vector.js';

export type ComparablePrimitive = Exclude<
  Primitive,
  | 'unknown'
  | 'variant'
  | 'file'
  | 'geometry'
  | 'geography'
  | `geometry(${string})`
  | `geography(${string})`
>;

export function combinedFieldIds(
  operands: readonly Pick<BoundValue, 'fieldIds'>[],
): Set<number> {
  return new Set(operands.flatMap((operand) => [...operand.fieldIds]));
}

export function alignedType(
  left: ComparablePrimitive,
  right: IcebergType,
  onFloatPromotion?: () => void,
): ComparablePrimitive;
export function alignedType(
  left: IcebergType,
  right: IcebergType,
  onFloatPromotion?: () => void,
): IcebergType;
export function alignedType(
  left: IcebergType,
  right: IcebergType,
  onFloatPromotion?: () => void,
): IcebergType {
  if (sameIcebergType(left, right) || right === 'unknown') {
    return left;
  }
  if (left === 'unknown') {
    return right;
  }
  if (typeof left === 'string' && typeof right === 'string') {
    const types = [left, right];
    if (types.includes('int') && types.includes('long')) {
      return 'long';
    }
    if (types.includes('int') && types.includes('float')) {
      onFloatPromotion?.();
      return 'float';
    }
    if (types.includes('double') &&
        (types.includes('int') || types.includes('float'))) {
      return 'double';
    }
    if (types.includes('date')) {
      if (types.includes('timestamp')) {
        return 'timestamp';
      }
      if (types.includes('timestamp_ns')) {
        return 'timestamp_ns';
      }
    }
    const a = decimalParts(left);
    const b = decimalParts(right);
    if (a && b && a[1] === b[1]) {
      return a[0] >= b[0] ? left : right;
    }
  }
  throw new IcebergError(
    'INVALID_ARGUMENT',
    'Incompatible Iceberg expression types',
  );
}

export function promoteValue(
  value: unknown,
  from: IcebergType,
  type: IcebergType,
): unknown {
  if (value == null || from === type || typeof type !== 'string') {
    return value;
  }
  if (from === 'date' && (type === 'timestamp' || type === 'timestamp_ns')) {
    return dateToTimestamp(int32(value, 'date'), type);
  }
  if (isVectorType(type)) {
    return vectorValue(type, value);
  }
  return primitiveValue(type, value);
}

export function evaluateAs(
  source: BoundValue,
  type: IcebergType,
  row: Row,
): unknown {
  return promoteValue(source.evaluate(row), source.type, type);
}

export function expressionLiteralType(value: unknown): Primitive {
  if (value == null) {
    return 'unknown';
  }
  if (typeof value === 'bigint') {
    return 'long';
  }
  if (typeof value === 'number') {
    if (Number.isInteger(value) && !Object.is(value, -0)) {
      if (value >= INT_MIN && value <= INT_MAX) {
        return 'int';
      }
      if (Number.isSafeInteger(value)) {
        return 'long';
      }
    }
    return 'double';
  }
  if (typeof value === 'boolean') {
    return 'boolean';
  }
  if (typeof value === 'string') {
    return 'string';
  }
  if (value instanceof Uint8Array) {
    return 'binary';
  }
  throw new IcebergError(
    'INVALID_ARGUMENT',
    'Iceberg expression literal requires an explicit type',
  );
}
