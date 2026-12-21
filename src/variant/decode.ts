import { IcebergError } from '../errors.js';
import { formatUuid, parseTime } from '../values/index.js';
import {
  variantArrayItems,
  variantDictionary,
  variantObjectMembers,
} from './containers.js';
import type { Variant, VariantValue } from './index.js';
import { variantScalar } from './scalar.js';
import {
  readVariantPrimitive,
  VariantType,
  variantType,
} from './values.js';
import { checkVariantDepth, variantBytes } from './value.js';

type Container =
  | {
      type: VariantType.Array;
      items: Iterator<Uint8Array, void, unknown>;
      value: VariantValue[] | undefined;
    }
  | {
      type: VariantType.Object;
      items: Iterator<[string, { bytes: Uint8Array }], void, unknown>;
      value: Record<string, VariantValue> | undefined;
    };

function decodeScalar(
  bytes: Uint8Array, type: VariantType, materialize: boolean,
): VariantValue {
  if (type === VariantType.Null && bytes.length === 1) {
    return null;
  }
  const primitive = readVariantPrimitive(bytes, type);
  if (primitive === undefined) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      `Invalid or unsupported Variant value type ${type}`,
    );
  }
  if (!materialize) {
    if (type === VariantType.Time && typeof primitive === 'bigint') {
      parseTime(primitive);
    }
    return null;
  }
  if (typeof primitive === 'number') {
    switch (type) {
      case VariantType.Int8:
      case VariantType.Int16:
      case VariantType.Int32:
        return BigInt(primitive);
      case VariantType.Date:
        return variantScalar({ type: 'date', value: primitive });
      case VariantType.Float:
        return variantScalar({ type: 'float', value: primitive });
    }
  }
  if (typeof primitive === 'bigint') {
    switch (type) {
      case VariantType.Decimal4:
      case VariantType.Decimal8:
      case VariantType.Decimal16: {
        const scale = bytes[1];
        if (scale === undefined) {
          throw new IcebergError(
            'CORRUPT_DATA',
            'Missing Variant decimal scale',
          );
        }
        return variantScalar({ type: 'decimal', unscaled: primitive, scale });
      }
      case VariantType.Time:
        return variantScalar({ type: 'time', value: parseTime(primitive) });
      case VariantType.Timestamp:
        return variantScalar({ type: 'timestamp', value: primitive });
      case VariantType.TimestampTz:
        return variantScalar({ type: 'timestamptz', value: primitive });
      case VariantType.TimestampNanos:
        return variantScalar({ type: 'timestamp_ns', value: primitive });
      case VariantType.TimestampTzNanos:
        return variantScalar({ type: 'timestamptz_ns', value: primitive });
    }
  }
  if (primitive instanceof Uint8Array) {
    if (type === VariantType.Uuid) {
      return variantScalar({ type: 'uuid', value: formatUuid(primitive) });
    }
    return Uint8Array.from(primitive);
  }
  return primitive;
}

export function decodeVariant(input: Variant): VariantValue {
  return readVariant(variantBytes(input), true);
}

export function variantForWrite(input: unknown): Variant {
  if (
    input === null || typeof input !== 'object' ||
    !('metadata' in input) || !(input.metadata instanceof Uint8Array) ||
    !('value' in input) || !(input.value instanceof Uint8Array)
  ) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'Variant writes require encoded metadata and value bytes. ' +
        'Use encodeVariant(value) from iceberg-typescript/variant.',
    );
  }
  const variant = variantBytes(input);
  readVariant(variant, false);
  return variant;
}

function readVariant(
  { metadata, value }: Variant,
  materialize: boolean,
): VariantValue {
  const dictionary = variantDictionary(metadata);
  const stack: Container[] = [];

  const read = (bytes: Uint8Array): VariantValue => {
    checkVariantDepth(stack.length);
    const type = variantType(bytes);
    if (type === VariantType.Array) {
      const array: VariantValue[] | undefined = materialize ? [] : undefined;
      stack.push({ type, items: variantArrayItems(bytes), value: array });
      return array ?? null;
    }
    if (type === VariantType.Object) {
      const members = variantObjectMembers(bytes, dictionary);
      const object: Record<string, VariantValue> | undefined =
        materialize ? {} : undefined;
      stack.push({ type, items: members.entries(), value: object });
      return object ?? null;
    }
    return decodeScalar(bytes, type, materialize);
  };

  const result = read(value);
  for (;;) {
    const frame = stack.at(-1);
    if (!frame) {
      return result;
    }
    if (frame.type === VariantType.Array) {
      const next = frame.items.next();
      if (next.done) {
        stack.pop();
      } else {
        const item = read(next.value);
        frame.value?.push(item);
      }
    } else {
      const next = frame.items.next();
      if (next.done) {
        stack.pop();
      } else {
        const [key, member] = next.value;
        const field = read(member.bytes);
        if (frame.value) {
          Object.defineProperty(frame.value, key, {
            value: field,
            enumerable: true,
            configurable: true,
            writable: true,
          });
        }
      }
    }
  }
}
