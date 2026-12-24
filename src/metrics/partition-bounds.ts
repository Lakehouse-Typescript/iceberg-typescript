import { decimalParts } from '../metadata/schema/schema.js';
import type { Primitive } from '../metadata/index.js';
import {
  decimalValue,
  formatDecimal,
  type partitionParameter,
  primitiveValue,
  startOfPartitionDay,
} from '../values/index.js';
import { decodeSingleValue, encodeSingleValue } from './bounds-values.js';
import { maxIntTruncateWidthWithoutOverflow } from '../values/partition.js';
import { truncateBound } from './truncation.js';
import {
  microsecondsPerHour,
  microsecondsPerSecond,
  nanosecondsPerHour,
  nanosecondsPerSecond,
} from '../units/time.js';

interface SourceBounds {
  lower: unknown;
  upper?: unknown;
}

function truncatedSourceBounds(
  type: Primitive,
  value: unknown,
  width: number,
): SourceBounds | undefined {
  if (type === 'string' || type === 'binary') {
    let prefix: Uint8Array;
    if (type === 'string') {
      const text = primitiveValue('string', value);
      let end = 0;
      let length = 0;
      for (const character of text) {
        if (length === width) {
          break;
        }
        end += character.length;
        length++;
      }
      if (length < width) {
        return { lower: value, upper: value };
      }
      prefix = encodeSingleValue(type, text.slice(0, end));
    } else {
      const bytes = encodeSingleValue(type, value);
      if (bytes.length < width) {
        return { lower: value, upper: value };
      }
      prefix = bytes.subarray(0, width);
    }
    const next = truncateBound(
      type,
      Buffer.concat([prefix, Buffer.of(0)]),
      { truncate: width },
      true,
    );
    return {
      lower: value,
      ...(next && { upper: decodeSingleValue(type, next) }),
    };
  }
  const offset = BigInt(width - 1);
  if (type === 'int' || type === 'long') {
    // Java's integer remainder calculation can overflow before it subtracts the
    // remainder.
    if (type === 'int' && width > maxIntTruncateWidthWithoutOverflow) {
      return;
    }
    const bits = type === 'int' ? 32 : 64;
    const lower =
      type === 'int'
        ? BigInt(primitiveValue('int', value))
        : primitiveValue('long', value);
    const min = -(1n << BigInt(bits - 1));
    const max = -min - 1n;
    // Values close to MIN can truncate below MIN and wrap to a non-multiple of
    // the width.
    if (lower % BigInt(width) !== 0n) {
      return { lower: min, upper: BigInt.asIntN(bits, lower + offset) };
    }
    return { lower, upper: lower + offset > max ? max : lower + offset };
  }
  const decimal = decimalParts(type);
  if (decimal) {
    const [precision, scale] = decimal;
    const max = 10n ** BigInt(precision) - 1n;
    const upper = decimalValue(type, value) + offset;
    return {
      lower: value,
      upper: formatDecimal(upper > max ? max : upper, scale),
    };
  }
}

export function microsecondHourBounds(
  lowerHour: number,
  upperHour: number,
): SourceBounds | undefined {
  if (
    !Number.isInteger(lowerHour) || !Number.isInteger(upperHour) ||
    lowerHour < -0x8000_0000 || upperHour > 0x7fff_ffff ||
    lowerHour > upperHour
  ) {
    return;
  }
  const min = -0x8000_0000_0000_0000n;
  const max = -min - 1n;
  const wrap = 0x1_0000_0000n;
  let lower = max;
  let upper = min;
  // A signed 64-bit timestamp can wrap the signed 32-bit hour at most once.
  for (const shift of [-wrap, 0n, wrap]) {
    const first = BigInt(lowerHour) + shift;
    const end = BigInt(upperHour) + shift + 1n;
    // Include the historical Java assignments around negative hour boundaries.
    const startMicros =
      (first <= 0n ? first - 1n : first) * microsecondsPerHour;
    const endMicros = end * microsecondsPerHour - 1n +
      (end < 0n ? microsecondsPerSecond : 0n);
    if (startMicros > max || endMicros < min) {
      continue;
    }
    if (startMicros < lower) {
      lower = startMicros < min ? min : startMicros;
    }
    if (endMicros > upper) {
      upper = endMicros > max ? max : endMicros;
    }
  }
  if (lower <= upper) {
    return { lower, upper };
  }
}

export function partitionSourceBounds(
  type: Primitive,
  transform: ReturnType<typeof partitionParameter>,
  value: unknown,
): SourceBounds | undefined {
  if (!transform || value == null) {
    return;
  }
  const { kind } = transform;
  if (kind === 'identity') {
    return Number.isNaN(value) ? undefined : { lower: value, upper: value };
  }
  if (kind === 'truncate' && 'width' in transform) {
    return truncatedSourceBounds(type, value, transform.width);
  }
  if (
    kind !== 'year' &&
    kind !== 'month' &&
    kind !== 'day' &&
    kind !== 'hour'
  ) {
    return;
  }
  if (typeof value !== 'number' || !Number.isInteger(value)) {
    return;
  }
  const nano = type === 'timestamp_ns' || type === 'timestamptz_ns';
  if (kind === 'hour' && !nano) {
    return microsecondHourBounds(value, value);
  }
  const period = BigInt(value);
  // Iceberg 0.10.0 and earlier could record the following partition for
  // negative values.
  const first =
    period <= 0n && !(type === 'date' && kind === 'day') ? period - 1n : period;
  const unitsPerHour = nano ? nanosecondsPerHour : microsecondsPerHour;
  const start = (index: bigint) =>
    kind === 'hour'
      ? index * unitsPerHour
      : startOfPartitionDay(kind, index) *
        (type === 'date' ? 1n : 24n * unitsPerHour);
  const min = type === 'date' ? -0x8000_0000n : -0x8000_0000_0000_0000n;
  const max = -min - 1n;
  const lower = start(first);
  const end = start(period + 1n);
  // Historical Java writers could store the final tick of the next period's
  // first second here.
  const upper =
    end -
    1n +
    (() => {
      if (type !== 'date' && end < 0n) {
        if (nano) {
          return nanosecondsPerSecond;
        }
        return microsecondsPerSecond;
      }
      return 0n;
    })();
  if (lower > max || upper < min) {
    return;
  }
  return { lower: lower < min ? min : lower, upper: upper > max ? max : upper };
}
