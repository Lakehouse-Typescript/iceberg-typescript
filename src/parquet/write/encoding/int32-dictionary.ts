import { requiredValue } from '../../../required-value.js';
import type { DecodedArray } from '../../types.js';
import type { DictionaryBuild } from './dictionary.js';

export const maxTypedDictionaryRows = 1_048_576;

function int32DictionaryResult(
  dictionary: DecodedArray,
  indexes: Int32Array,
): DictionaryBuild {
  const bytes =
    dictionary.length * 4 +
    Math.ceil((indexes.length * Math.ceil(Math.log2(dictionary.length))) / 8);
  return 2 * bytes <= indexes.length * 4 ? { dictionary, indexes } : {};
}

export function buildRequiredInt32Dictionary(
  values: DecodedArray,
  lower: number,
  upper: number,
  limit: number | undefined,
): DictionaryBuild | undefined {
  if (values.length < 2048 || values.length > maxTypedDictionaryRows) {
    return;
  }
  const range = upper - lower + 1;
  if (range > 8192) {
    return;
  }
  // The sample can miss values just outside its bounds.
  const margin = Math.min(64, Math.floor((8192 - range) / 2));
  const first = lower - margin;
  const capacity = range + 2 * margin;
  const seen = new Uint32Array(capacity);
  const indexes = new Int32Array(values.length);
  if (values instanceof Int32Array) {
    const dictionary = new Int32Array(seen.length);
    let distinct = 0;
    for (let slot = 0; slot < values.length; slot++) {
      const value = requiredValue(
        values[slot],
        "buildRequiredInt32Dictionary values element",
      );
      const offset = value - first;
      let code = seen[offset];
      if (code === undefined) {
        return;
      }
      if (!code) {
        if (limit !== undefined && (distinct + 1) * 4 > limit) {
          return {};
        }
        dictionary[distinct++] = value;
        code = seen[offset] = distinct;
      }
      indexes[slot] = code - 1;
    }
    return int32DictionaryResult(dictionary.subarray(0, distinct), indexes);
  }
  return buildUnpackedInt32Dictionary(
    values, first, upper + margin, limit, seen, indexes,
  );
}

function buildUnpackedInt32Dictionary(
  values: DecodedArray,
  first: number,
  last: number,
  limit: number | undefined,
  seen: Uint32Array,
  indexes: Int32Array,
): DictionaryBuild | undefined {
  const dictionary: number[] = [];
  for (let slot = 0; slot < values.length; slot++) {
    const value = values[slot];
    if (
      typeof value !== 'number' ||
      (value | 0) !== value ||
      value < first ||
      value > last
    ) {
      return;
    }
    const offset = value - first;
    let code = requiredValue(
      seen[offset],
      "buildUnpackedInt32Dictionary seen element",
    );
    if (!code) {
      code = dictionary.push(value);
      if (limit !== undefined && code * 4 > limit) {
        return {};
      }
      seen[offset] = code;
    }
    indexes[slot] = code - 1;
  }
  return int32DictionaryResult(dictionary, indexes);
}

export function sampleInt32Dictionary(
  values: DecodedArray,
  count: number,
): { lower: number; upper: number; worthwhile: boolean } | undefined {
  const sample = new Int32Array(count);
  const last = values.length - 1;
  let lower = Infinity;
  let upper = -Infinity;
  let ascending = true;
  let descending = true;
  let previous: number | undefined;
  let runs = 0;
  for (let i = 0; i < count; i++) {
    const value = values[Math.floor((i * last) / (count - 1))];
    if (typeof value !== 'number' || (value | 0) !== value) {
      return;
    }
    sample[i] = value;
    if (value < lower) {
      lower = value;
    }
    if (value > upper) {
      upper = value;
    }
    if (value !== previous) {
      runs++;
      if (previous !== undefined) {
        ascending &&= value > previous;
        descending &&= value < previous;
      }
      previous = value;
    }
  }
  if (ascending || descending) {
    return { lower, upper, worthwhile: runs <= count * 0.9 };
  }

  const range = upper - lower + 1;
  if (range > 8192) {
    return { lower, upper, worthwhile: new Set(sample).size <= count * 0.9 };
  }
  const seen = new Uint32Array(Math.ceil(range / 32));
  let distinct = 0;
  for (const value of sample) {
    const offset = value - lower;
    const word = offset >>> 5;
    const bit = 1 << (offset & 31);
    const previous = requiredValue(
      seen[word],
      "sampleInt32Dictionary seen element",
    );
    if ((previous & bit) === 0) {
      distinct++;
      seen[word] = previous | bit;
    }
  }
  return { lower, upper, worthwhile: distinct <= count * 0.9 };
}
