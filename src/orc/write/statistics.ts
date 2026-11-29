import { LONG_MAX } from '../../metadata/values.js';
import { OrcProtoWriter } from './wire.js';

const LONG_MIN = -LONG_MAX - 1n;

export interface OrcIntegerBounds {
  kind: 'integer' | 'date';
  minimum: bigint;
  maximum: bigint;
  sum: bigint | undefined;
}

export interface OrcColumnStatistics {
  count: bigint;
  hasNull: boolean;
  bytes: bigint;
  bounds?: OrcIntegerBounds;
}

function addLong(left: bigint | undefined, right: bigint | undefined) {
  if (left !== undefined && right !== undefined) {
    const sum = left + right;
    return sum >= LONG_MIN && sum <= LONG_MAX ? sum : undefined;
  }
}

export function integerBounds(
  values: readonly bigint[],
  kind: OrcIntegerBounds['kind'],
): OrcIntegerBounds | undefined {
  const first = values[0];
  if (first === undefined) {
    return;
  }
  let minimum = first;
  let maximum = first;
  let sum = kind === 'integer' ? 0n : undefined;
  for (const value of values) {
    if (value < minimum) {
      minimum = value;
    }
    if (value > maximum) {
      maximum = value;
    }
    sum = addLong(sum, value);
  }
  return { kind, minimum, maximum, sum };
}

export function mergeColumnStatistics(
  target: OrcColumnStatistics,
  source: OrcColumnStatistics,
): void {
  target.count += source.count;
  target.hasNull ||= source.hasNull;
  target.bytes += source.bytes;
  const bounds = source.bounds;
  const merged = target.bounds;
  if (!bounds) {
    return;
  }
  if (!merged) {
    target.bounds = { ...bounds };
    return;
  }
  if (bounds.minimum < merged.minimum) {
    merged.minimum = bounds.minimum;
  }
  if (bounds.maximum > merged.maximum) {
    merged.maximum = bounds.maximum;
  }
  merged.sum = addLong(merged.sum, bounds.sum);
}

export function orcColumnStatistics(
  stats: OrcColumnStatistics,
): OrcProtoWriter {
  const message = new OrcProtoWriter()
    .uint(1, stats.count)
    .uint(10, Number(stats.hasNull))
    .uint(11, stats.bytes);
  const bounds = stats.bounds;
  if (bounds) {
    const values = new OrcProtoWriter()
      .sint(1, bounds.minimum)
      .sint(2, bounds.maximum);
    if (bounds.sum !== undefined) {
      values.sint(3, bounds.sum);
    }
    message.message(bounds.kind === 'integer' ? 2 : 7, values);
  }
  return message;
}
