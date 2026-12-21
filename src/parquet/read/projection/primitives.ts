import type { Primitive } from '../../../metadata/index.js';
import { isVectorType } from '../../../metadata/schema/vector.js';
import { vectorValue } from '../../../values/vector.js';
import { parquetVariant } from '../../../variant/shredded.js';
import type { SchemaTree } from '../../types.js';
import { parquetPrimitiveReader } from '../values/index.js';
import type { ParquetValueReader } from '../columns/page-values.js';

export function parquetPrimitiveProjection(
  source: SchemaTree,
  target: Primitive,
  aliases: ReadonlyMap<SchemaTree, string>,
  unscaled: boolean,
): ParquetValueReader {
  if (isVectorType(target)) {
    return (value) =>
      value == null ? null : vectorValue(target, value, 'CORRUPT_DATA');
  }
  if (target === 'variant') {
    return (value) =>
      value == null ? null : parquetVariant(source, value, aliases);
  }
  return parquetPrimitiveReader(source.element, target, unscaled);
}
