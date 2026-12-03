import { IcebergError } from '../errors.js';
import { object } from '../metadata/schema/values.js';
import { binary } from '../values/conversion.js';
import { maxVariantDepth } from './limits.js';

/** The lossless Iceberg representation of a non-null Variant column. */
export interface Variant {
  metadata: Uint8Array;
  value: Uint8Array;
}

export function variantBytes(input: unknown): Variant {
  const variant = object(input, 'Variant');
  return { metadata: binary(variant.metadata), value: binary(variant.value) };
}

export function checkVariantDepth(depth: number): void {
  if (depth > maxVariantDepth) {
    throw new IcebergError(
      'DATA_SIZE_LIMIT',
      `Variant nesting depth exceeds ${maxVariantDepth}`,
    );
  }
}
