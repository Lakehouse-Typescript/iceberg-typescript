import { IcebergError } from '../errors.js';
import type { VectorElement, VectorType } from '../metadata/index.js';
import { requireVectorParts } from '../metadata/schema/vector.js';

function roundEven(value: number): number {
  const floor = Math.floor(value);
  const fraction = value - floor;
  return fraction > 0.5 || (fraction === 0.5 && floor % 2 !== 0)
    ? floor + 1 : floor;
}

export function float16Bits(value: number): number | undefined {
  if (!Number.isFinite(value)) {
    return;
  }
  const sign = value < 0 || Object.is(value, -0) ? 0x8000 : 0;
  const magnitude = Math.abs(value);
  if (magnitude < 2 ** -14) {
    return sign | roundEven(magnitude * 2 ** 24);
  }
  let exponent = Math.floor(Math.log2(magnitude));
  let significand = roundEven(magnitude / 2 ** (exponent - 10));
  if (significand === 2048) {
    exponent++;
    significand = 1024;
  }
  if (exponent > 15) {
    return;
  }
  return sign | ((exponent + 15) << 10) | (significand - 1024);
}

function halfValue(bits: number): number {
  const sign = bits & 0x8000 ? -1 : 1;
  const exponent = (bits >> 10) & 31;
  const fraction = bits & 1023;
  return sign * (exponent === 0
    ? fraction * 2 ** -24
    : (1024 + fraction) * 2 ** (exponent - 25));
}

function isVectorArray(value: unknown): value is ArrayLike<unknown> {
  return Array.isArray(value) ||
    (ArrayBuffer.isView(value) && 'length' in value &&
      typeof value.length === 'number');
}

function integerWidth(element: VectorElement): number | undefined {
  switch (element) {
    case 'int8': return 8;
    case 'int16': return 16;
    case 'int32': return 32;
  }
}

export function vectorValue(
  type: VectorType,
  value: unknown,
  code: 'INVALID_ARGUMENT' | 'CORRUPT_DATA' = 'INVALID_ARGUMENT',
): (number | bigint)[] {
  const { element, dimension } = requireVectorParts(type);
  if (!isVectorArray(value) || value.length !== dimension) {
    throw new IcebergError(code, `Expected ${dimension} elements for ${type}`);
  }
  const result: (number | bigint)[] = [];
  for (let index = 0; index < dimension; index++) {
    const item = value[index];
    if (element === 'int64') {
      if ((typeof item !== 'bigint' &&
        !(typeof item === 'number' && Number.isSafeInteger(item))) ||
        BigInt(item) < -(1n << 63n) || BigInt(item) >= 1n << 63n) {
        throw new IcebergError(code, `Invalid ${element} vector element`);
      }
      result.push(BigInt(item));
      continue;
    }
    if (typeof item !== 'number' || !Number.isFinite(item)) {
      throw new IcebergError(code, `Invalid ${element} vector element`);
    }
    const bits = integerWidth(element);
    if (bits !== undefined) {
      if (!Number.isInteger(item) || item < -(2 ** (bits - 1)) ||
        item >= 2 ** (bits - 1)) {
        throw new IcebergError(code, `Invalid ${element} vector element`);
      }
      result.push(item);
    } else if (element === 'float16') {
      const bits = float16Bits(item);
      if (bits === undefined) {
        throw new IcebergError(code, 'Invalid float16 vector element');
      }
      result.push(halfValue(bits));
    } else {
      const number = element === 'float32' ? Math.fround(item) : item;
      if (!Number.isFinite(number)) {
        throw new IcebergError(code, `Invalid ${element} vector element`);
      }
      result.push(number);
    }
  }
  return result;
}

export function vectorsEqual(
  type: VectorType, left: unknown, right: unknown,
): boolean {
  const a = vectorValue(type, left);
  const b = vectorValue(type, right);
  return a.every((value, index) => Object.is(value, b[index]));
}
