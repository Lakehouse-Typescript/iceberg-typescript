import { IcebergError } from '../errors.js';
import { isVariantScalar } from './scalar.js';
import { checkVariantDepth } from './value.js';
import type { Variant, VariantInput } from './index.js';
import {
  encodeContainer, encodeVariantDictionary, encodeVariantObject, type Member,
} from './containers.js';
import {
  encodeVariantScalar, floatingBytes, integerBytes, stringBytes,
  variableBytes, variantNull,
} from './primitive.js';

/** Encodes JavaScript values in the Parquet Variant v1 binary format. */
export function encodeVariant(input: VariantInput): Variant {
  const names = new Map<string, number>();
  const active = new Set<object>();
  const encode = (value: unknown): Uint8Array => {
    checkVariantDepth(active.size);
    if (value === null) {
      return variantNull();
    }
    if (value instanceof Uint8Array) {
      return variableBytes(15, value);
    }
    switch (typeof value) {
      case 'boolean':
        return Buffer.of((value ? 1 : 2) << 2);
      case 'number':
        return floatingBytes(value, false);
      case 'bigint':
        return integerBytes(6, value, 8);
      case 'string':
        if (!value.isWellFormed()) {
          throw new IcebergError(
            'INVALID_ARGUMENT',
            'Variant string contains an unpaired surrogate',
          );
        }
        return stringBytes(value);
      case 'object':
        break;
      default:
        throw new IcebergError(
          'UNSUPPORTED_FEATURE',
          'Unsupported Variant input: ' + typeof value,
        );
    }
    if (isVariantScalar(value)) {
      return encodeVariantScalar(value);
    }
    if (active.has(value)) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        'Variant input contains a cycle',
      );
    }
    active.add(value);
    try {
      if (Array.isArray(value)) {
        const items: Uint8Array[] = [];
        for (let index = 0; index < value.length; index++) {
          if (!Object.hasOwn(value, index)) {
            throw new IcebergError(
              'INVALID_ARGUMENT',
              'Variant input contains a sparse array',
            );
          }
          items.push(encode(value[index]));
        }
        return encodeContainer(items);
      }
      const prototype: unknown = Object.getPrototypeOf(value);
      if (prototype !== Object.prototype && prototype !== null) {
        throw new IcebergError(
          'INVALID_ARGUMENT',
          'Variant input must use plain objects',
        );
      }
      const fields = new Map<string, Member>();
      const entries: [string, unknown][] = Object.entries(value);
      for (const [name, field] of entries) {
        if (!name.isWellFormed()) {
          throw new IcebergError(
            'INVALID_ARGUMENT',
            'Variant field name contains an unpaired surrogate',
          );
        }
        let id = names.get(name);
        if (id === undefined) {
          id = names.size;
          names.set(name, id);
        }
        fields.set(name, { id, bytes: encode(field) });
      }
      return encodeVariantObject(fields);
    } finally {
      active.delete(value);
    }
  };
  const value = encode(input);
  return { metadata: encodeVariantDictionary([...names.keys()]), value };
}
