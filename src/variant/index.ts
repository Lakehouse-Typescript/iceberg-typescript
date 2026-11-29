import type { VariantScalar } from './scalar.js';

export {
  emptyVariantObject,
  encodeVariantDictionary,
  encodeVariantObject,
  unpackVariant,
  variantArrayItems,
  variantDictionary,
  variantObjectMembers,
  type VariantDictionary,
} from './containers.js';
export { encodeVariant } from './encode.js';
export { encodeShreddedVariantPrimitive } from './primitive.js';
export { parquetVariant } from './shredded.js';
export { variantBytes, type Variant } from './value.js';

export type VariantValue =
  | null
  | boolean
  | number
  | bigint
  | string
  | Uint8Array
  | VariantScalar
  | readonly VariantValue[]
  | { readonly [key: string]: VariantValue };
export type VariantInput = VariantValue;
