import type { avroFieldReader } from '../../avro/records/schema.js';
import { IcebergError } from '../../errors.js';
import { bytesOrNull } from '../field-validation.js';
import type { PartitionSummary } from '../model.js';

export function readPartitionSummary(
  get: ReturnType<typeof avroFieldReader>,
): PartitionSummary {
  const containsNull = get(509);
  const containsNaN = get(518) ?? null;
  if (
    typeof containsNull !== 'boolean' ||
    (containsNaN !== null && typeof containsNaN !== 'boolean')
  ) {
    throw new IcebergError('CORRUPT_DATA', 'Invalid partition summary');
  }
  const lower = get(510);
  const upper = get(511);
  return {
    containsNull,
    containsNaN,
    ...(lower === undefined || upper === undefined
      ? { boundsOmitted: true } : {}),
    lowerBound: bytesOrNull(lower),
    upperBound: bytesOrNull(upper),
  };
}
