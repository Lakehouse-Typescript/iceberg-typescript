import { requiredValue } from '../../required-value.js';
import type { LocalReadIdentity } from '../../io/types.js';
import type { PackedUtf8 } from '../../rows/packed-utf8.js';
import type { PackedBinaryValues } from '../../io/read/binary-cache.js';
import { LocalReadCache } from '../../io/local/read-cache.js';
import type { NullableInt32Slice, Utf8ColumnSlice }
  from '../../rows/batches.js';
import { validBitmap, copyNullBits } from '../../rows/validity-bitmap.js';
import { packUtf8Dictionary } from '../../rows/packed-utf8.js';
import { IcebergError } from '../../errors.js';
import type { OrcTail } from './file-tail.js';
import { bytesPerMebibyte } from '../../units/bytes.js';

export interface OrcStringDictionary {
  readonly bytes: Buffer[];
  readonly values: (string | undefined)[];
}

export interface PackedOrcDictionary {
  readonly dictionary: PackedUtf8;
  readonly indexes: Uint32Array;
  readonly nullCount: number;
  readonly presence?: {
    readonly definitions: Uint8Array;
    readonly checkpoints: Uint32Array;
  };
}

type CachedOrcColumn = { readonly bytes: number } & (
  | { readonly values: readonly unknown[] | Int32Array }
  | { readonly binary: PackedBinaryValues }
  | { readonly text: PackedUtf8 }
  | { readonly dictionary: PackedOrcDictionary }
);

export const orcCachedColumns = new LocalReadCache<CachedOrcColumn>(
  8 * bytesPerMebibyte,
  (column) => column.bytes,
);
export const orcDictionaryPackBudget = 8 * bytesPerMebibyte;
export const orcDictionaryCheckpointRows = 256;
export const orcTextCacheBudget = 2 * bytesPerMebibyte;
export const orcBinaryCacheBudget = bytesPerMebibyte;

export function cachedOrcText(
  values: unknown[],
  dictionary?: OrcStringDictionary,
): CachedOrcColumn | undefined {
  let bytes = values.length * 8 + 64;
  if (bytes > orcTextCacheBudget) {
    return;
  }
  // Dictionary lookups already share decoded strings across rows.
  if (dictionary && dictionary.values.length <= values.length) {
    for (const text of dictionary.values) {
      if (text !== undefined) {
        bytes += 24 + text.length * 2;
      }
    }
    return bytes <= orcTextCacheBudget ? { values, bytes } : undefined;
  }
  const unique = new Map<string, string>();
  for (let index = 0; index < values.length; index++) {
    const text = values[index];
    if (text === null) {
      continue;
    }
    if (typeof text !== 'string') {
      return;
    }
    const previous = unique.get(text);
    if (previous !== undefined) {
      values[index] = previous;
    } else {
      bytes += 24 + text.length * 2;
      if (bytes > orcTextCacheBudget) {
        return;
      }
      unique.set(text, text);
    }
  }
  return { values, bytes };
}

export function columnCacheFile(
  tail: OrcTail,
  local?: LocalReadIdentity,
): string | undefined {
  if (local && !tail.encryption && !tail.readLimits) {
    return orcCachedColumns.repeatedFile(local.path, local.fingerprint);
  }
}

export function sliceOrcValidity(
  bitmap: Uint8Array | undefined,
  start: number,
  end: number,
): Pick<NullableInt32Slice, 'nullBitmap' | 'nullCount'> {
  if (!bitmap) {
    return { nullCount: 0 };
  }
  const nullBitmap = validBitmap(end - start);
  const nullCount = copyNullBits(bitmap, start, end, nullBitmap, 0);
  return { nullCount, ...(nullCount && { nullBitmap }) };
}

export function orcTextSlice(
  packed: PackedUtf8,
  start: number,
  end: number,
): Utf8ColumnSlice {
  return { length: end - start, spans: [{ packed, start, end }] };
}

function dictionaryIndexAt(
  presence: NonNullable<PackedOrcDictionary['presence']>,
  row: number,
): number {
  const block = Math.floor(row / orcDictionaryCheckpointRows);
  const start = block * orcDictionaryCheckpointRows;
  let index = requiredValue(
    presence.checkpoints[block],
    "dictionaryIndexAt checkpoints element",
  );
  for (let i = start; i < row; i++) {
    index += requiredValue(
      presence.definitions[i],
      "dictionaryIndexAt definitions element",
    );
  }
  return index;
}

export function packOrcDictionary(
  column: PackedOrcDictionary,
  start: number,
  end: number,
): PackedUtf8 {
  const { dictionary, indexes, presence } = column;
  const values = presence
    ? indexes.subarray(
        dictionaryIndexAt(presence, start),
        dictionaryIndexAt(presence, end),
      )
    : indexes.subarray(start, end);
  const packed = packUtf8Dictionary(
    dictionary,
    values,
    end - start,
    presence?.definitions.subarray(start, end),
    orcDictionaryPackBudget,
    'ORC',
  );
  if (!packed) {
    throw new IcebergError(
      'DATA_SIZE_LIMIT',
      'ORC dictionary batch exceeded its byte budget',
    );
  }
  return packed;
}

export function alignOrcStructText(
  text: PackedUtf8,
  parents: readonly boolean[] | undefined,
  count: number,
): PackedUtf8 {
  if (!parents) {
    return text;
  }
  const valueOffsets = new Int32Array(count + 1);
  const nullBitmap = new Uint8Array(Math.ceil(count / 8));
  let physical = 0;
  let valid = 0;
  for (let row = 0; row < count; row++) {
    if (parents[row]) {
      if (
        !text.nullBitmap ||
        ((requiredValue(
          text.nullBitmap[physical >>> 3],
          "alignOrcStructText null-bitmap byte",
        ) & (1 << (physical & 7))) !== 0)
      ) {
        const slot = row >>> 3;
        nullBitmap[slot] = requiredValue(
          nullBitmap[slot],
          "alignOrcStructText null-bitmap byte",
        ) | (1 << (row & 7));
        valid++;
      }
      physical++;
    }
    valueOffsets[row + 1] = requiredValue(
      text.valueOffsets[physical],
      "alignOrcStructText valueOffsets boundary",
    );
  }
  const nullCount = count - valid;
  return {
    length: count,
    valueOffsets,
    data: text.data,
    nullCount,
    ...(nullCount && { nullBitmap }),
  };
}

export function alignOrcStructInts(
  values: readonly unknown[] | Int32Array,
  parents: readonly boolean[] | undefined,
  count: number,
): NullableInt32Slice {
  if (!parents && values instanceof Int32Array) {
    return { length: count, intValues: values, nullCount: 0 };
  }
  const intValues = new Int32Array(count);
  const nullBitmap = new Uint8Array(Math.ceil(count / 8));
  let physical = 0;
  let valid = 0;
  for (let row = 0; row < count; row++) {
    if (parents && !parents[row]) {
      continue;
    }
    const value = values[physical++];
    if (value == null) {
      continue;
    }
    if (typeof value !== 'number') {
      throw new IcebergError('CORRUPT_DATA', 'Expected an ORC integer');
    }
    intValues[row] = value;
    const slot = row >>> 3;
    nullBitmap[slot] = requiredValue(
      nullBitmap[slot],
      "alignOrcStructInts null-bitmap byte",
    ) | (1 << (row & 7));
    valid++;
  }
  const nullCount = count - valid;
  return {
    length: count,
    intValues,
    nullCount,
    ...(nullCount && { nullBitmap }),
  };
}
