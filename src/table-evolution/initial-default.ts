import {
  jsonDefault,
  readBinaryDefault,
} from '../metadata/schema/field-values.js';
import {
  decimalParts, fixedSize, isArray, object, stringifyIcebergJson,
} from '../metadata/index.js';
import type { IcebergType } from '../metadata/index.js';
import {
  dateToTimestamp, isDatePromotion, isTemporalLiteralType, parseDate,
  parseTimestamp, primitiveValue,
} from '../values/index.js';

function sameInitialItems(
  beforeType: IcebergType,
  afterType: IcebergType,
  before: unknown,
  after: unknown,
): boolean {
  return (
    isArray(before) &&
    isArray(after) &&
    before.length === after.length &&
    before.every((value, elementIndex) =>
      sameInitialDefault(
        beforeType, afterType, value, after[elementIndex],
      ),
    )
  );
}

export function sameInitialDefault(
  beforeType: IcebergType,
  afterType: IcebergType,
  before: unknown,
  after: unknown,
): boolean {
  if (before == null || after == null) {
    return before == null && after == null;
  }
  if (
    beforeType === 'float' &&
    (afterType === 'float' || afterType === 'double')
  ) {
    return Object.is(
      jsonDefault(beforeType, before),
      jsonDefault(afterType, after),
    );
  }
  if (isDatePromotion(beforeType, afterType)) {
    return (
      dateToTimestamp(parseDate(before), afterType) ===
      parseTimestamp(afterType, after)
    );
  }
  if (isTemporalLiteralType(beforeType) && beforeType === afterType) {
    return (
      primitiveValue(beforeType, before) === primitiveValue(beforeType, after)
    );
  }
  if (beforeType === 'uuid' && afterType === 'uuid') {
    return primitiveValue('uuid', before) === primitiveValue('uuid', after);
  }
  if (typeof beforeType === 'string' && typeof afterType === 'string') {
    if (decimalParts(beforeType) && decimalParts(afterType)) {
      return jsonDefault(beforeType, before) === jsonDefault(afterType, after);
    }
    const width = beforeType.startsWith('fixed[')
      ? fixedSize(beforeType)
      : undefined;
    if (
      (beforeType === 'binary' && afterType === 'binary') ||
      (width !== undefined && width === fixedSize(afterType))
    ) {
      const first = readBinaryDefault(before, width);
      const next = readBinaryDefault(after, width);
      return (
        first.length === next.length &&
        first.every((byte, index) => byte === next[index])
      );
    }
  }
  if (typeof beforeType !== 'string' && typeof afterType !== 'string') {
    return sameComplexInitialDefault(beforeType, afterType, before, after);
  }
  return stringifyIcebergJson(before) === stringifyIcebergJson(after);
}

function sameComplexInitialDefault(
  beforeType: Exclude<IcebergType, string>,
  afterType: Exclude<IcebergType, string>,
  before: unknown,
  after: unknown,
): boolean {
  if (beforeType.type === 'list' && afterType.type === 'list') {
    return sameInitialItems(
      beforeType.element,
      afterType.element,
      before,
      after,
    );
  }
  if (beforeType.type === 'map' && afterType.type === 'map') {
    const a = object(before, 'initial map default');
    const b = object(after, 'initial map default');
    return (
      sameInitialItems(beforeType.key, afterType.key, a.keys, b.keys) &&
      sameInitialItems(beforeType.value, afterType.value, a.values, b.values)
    );
  }
  if (beforeType.type === 'struct' && afterType.type === 'struct') {
    const a = object(before, 'initial struct default');
    const b = object(after, 'initial struct default');
    return (
      Object.keys(a).length === Object.keys(b).length &&
      Object.entries(a).every(([id, value]) => {
        if (!Object.hasOwn(b, id)) {
          return false;
        }
        const source = beforeType.fields.find(
          (field) => String(field.id) === id,
        );
        const target = afterType.fields.find(
          (field) => String(field.id) === id,
        );
        return source && target
          ? sameInitialDefault(source.type, target.type, value, b[id])
          : stringifyIcebergJson(value) === stringifyIcebergJson(b[id]);
      })
    );
  }
  return stringifyIcebergJson(before) === stringifyIcebergJson(after);
}
