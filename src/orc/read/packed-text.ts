import { requiredValue } from '../../required-value.js';
import { isAscii, isUtf8 } from 'node:buffer';
import { IcebergError } from '../../errors.js';
import { Encoding, OrcKind, Stream, streamKey } from '../schema.js';
import type { Proto } from '../wire.js';
import type { PackedUtf8 } from '../../rows/packed-utf8.js';
import { decodeUtf8 } from '../../values/index.js';
import {
  orcCachedColumns,
  orcDictionaryCheckpointRows,
  orcDictionaryPackBudget,
  orcTextCacheBudget,
} from './column-cache.js';
import type { PackedOrcDictionary } from './column-cache.js';
import type { OrcColumnStreams } from './column-streams.js';
import { orcTypeAt } from './file-tail.js';
import { orcDictionarySize } from '../read-limits.js';

const EMPTY = Buffer.alloc(0);

function packedPresence(
  input: OrcColumnStreams,
  id: number,
  count: number,
) {
  const present = input.streams.has(streamKey(id, Stream.Present))
    ? input.bits(id, Stream.Present, count)
    : undefined;
  let nonNull = count;
  if (present) {
    nonNull = 0;
    for (const row of present) {
      if (row) {
        nonNull++;
      }
    }
  }
  return { present, nonNull };
}

function makePackedText(
  data: Buffer,
  lengths: readonly number[],
  present: readonly boolean[] | undefined,
  count: number,
  nonNull: number,
): PackedUtf8 {
  const ascii = isAscii(data);
  const valueOffsets = new Int32Array(count + 1);
  const nullCount = count - nonNull;
  const nullBitmap = nullCount
    ? new Uint8Array(Math.ceil(count / 8))
    : undefined;
  let offset = 0;
  let index = 0;
  for (let row = 0; row < count; row++) {
    if (!present || present[row]) {
      const length = lengths[index++];
      if (length === undefined || length > data.length - offset) {
        throw new IcebergError('CORRUPT_DATA', 'Invalid ORC stream bounds');
      }
      const end = offset + length;
      if (!ascii) {
        const bytes = data.subarray(offset, end);
        if (!isUtf8(bytes)) {
          decodeUtf8(bytes);
        }
      }
      offset = end;
      if (nullBitmap) {
        const slot = row >>> 3;
        nullBitmap[slot] = requiredValue(
          nullBitmap[slot],
          "makePackedText null-bitmap byte",
        ) | (1 << (row & 7));
      }
    }
    valueOffsets[row + 1] = offset;
  }
  if (offset !== data.length) {
    throw new IcebergError(
      'CORRUPT_DATA',
      'Unexpected trailing ORC string or binary data',
    );
  }
  return {
    length: count,
    nullCount,
    valueOffsets,
    data,
    ...(nullBitmap && { nullBitmap }),
  };
}

function dictionaryOffsets(
  lengths: readonly number[],
  data: Buffer,
  items: number,
): Int32Array {
  const valueOffsets = new Int32Array(items + 1);
  let end = 0;
  for (let item = 0; item < items; item++) {
    const length = lengths[item];
    if (length === undefined || length > data.length - end) {
      throw new IcebergError('CORRUPT_DATA', 'Invalid ORC stream bounds');
    }
    end += length;
    valueOffsets[item + 1] = end;
  }
  if (end !== data.length) {
    throw new IcebergError(
      'CORRUPT_DATA',
      'Unexpected trailing ORC string or binary data',
    );
  }
  return valueOffsets;
}

function dictionaryIndexes(
  input: OrcColumnStreams,
  id: number,
  nonNull: number,
  count: number,
  items: number,
  data: Buffer,
  valueOffsets: Int32Array,
  offsetBytes: number,
): Uint32Array | undefined {
  // Like the row reader, validate UTF-8 only in referenced dictionary
  // entries.
  const validated = isAscii(data) ? undefined : new Uint8Array(items);
  const source = input.integer(id, Stream.Data, nonNull, false, true);
  const indexes = new Uint32Array(nonNull);
  // A bounded stripe fits the same offset and byte limits in every batch
  // slice.
  let packedBytes =
    offsetBytes + (nonNull < count ? Math.ceil(count / 8) : 0);
  for (let row = 0; row < nonNull; row++) {
    const index = source[row];
    if (index === undefined || index < 0 || index >= items) {
      throw new IcebergError('CORRUPT_DATA', 'Invalid ORC dictionary index');
    }
    const start = requiredValue(
      valueOffsets[index],
      "dictionaryIndexes valueOffsets boundary",
    );
    const stop = requiredValue(
      valueOffsets[index + 1],
      "dictionaryIndexes valueOffsets boundary",
    );
    if (validated && !validated[index]) {
      const entry = data.subarray(start, stop);
      if (!isUtf8(entry)) {
        decodeUtf8(entry);
      }
      validated[index] = 1;
    }
    packedBytes += stop - start;
    if (packedBytes > orcDictionaryPackBudget) {
      return;
    }
    indexes[row] = index;
  }
  return indexes;
}

function dictionaryPresence(
  present: readonly boolean[],
  count: number,
): NonNullable<PackedOrcDictionary['presence']> {
  const definitions = new Uint8Array(count);
  const checkpoints = new Uint32Array(
    Math.floor(count / orcDictionaryCheckpointRows) + 1,
  );
  let index = 0;
  for (let row = 0; row < count; row++) {
    if (row % orcDictionaryCheckpointRows === 0) {
      checkpoints[row / orcDictionaryCheckpointRows] = index;
    }
    if (present[row]) {
      definitions[row] = 1;
      index++;
    }
  }
  if (count % orcDictionaryCheckpointRows === 0) {
    checkpoints[count / orcDictionaryCheckpointRows] = index;
  }
  return { definitions, checkpoints };
}

export function packedText(
  input: OrcColumnStreams,
  id: number,
  count: number,
): PackedUtf8 | PackedOrcDictionary | undefined {
  const { kind } = orcTypeAt(input.tail.types, id);
  if (
    !count ||
    input.seeks ||
    input.tail.encryption ||
    (kind !== OrcKind.String &&
      kind !== OrcKind.Char &&
      kind !== OrcKind.Varchar)
  ) {
    return;
  }
  const encoding = input.encoding(id);
  const mode = encoding.number(1);
  if (mode === Encoding.Dictionary || mode === Encoding.DictionaryV2) {
    return packedDictionary(input, id, count, encoding);
  }
  if (mode !== Encoding.Direct && mode !== Encoding.DirectV2) {
    return;
  }
  const key =
    input.columnCacheKey === undefined
      ? undefined
      : input.columnCacheKey + '/' + id + '/' + count + '/packed-text';
  const cached = key === undefined ? undefined : orcCachedColumns.get(key);
  if (cached && 'text' in cached) {
    return cached.text;
  }
  const { present, nonNull } = packedPresence(input, id, count);
  // Direct ORC strings are already concatenated UTF-8. Length and presence
  // streams give the Arrow offsets.
  const lengths = nonNull ? input.lengths(id, nonNull) : [];
  const data = nonNull ? input.stream(id, Stream.Data) : EMPTY;
  if (data.byteLength > 0x7fffffff) {
    return;
  }
  const text = makePackedText(data, lengths, present, count, nonNull);
  if (key !== undefined) {
    const bytes =
      data.buffer.byteLength +
      text.valueOffsets.byteLength +
      (text.nullBitmap?.byteLength ?? 0) +
      96;
    orcCachedColumns.set(key, { text, bytes }, { ifFits: true });
  }
  return text;
}

function packedDictionary(
  input: OrcColumnStreams,
  id: number,
  count: number,
  encoding: Proto,
): PackedOrcDictionary | undefined {
  const key =
    input.columnCacheKey === undefined
      ? undefined
      : input.columnCacheKey + '/' + id + '/' + count + '/packed-dictionary';
  const cached = key === undefined ? undefined : orcCachedColumns.get(key);
  if (cached && 'dictionary' in cached) {
    return cached.dictionary;
  }

  const offsetBytes = (count + 1) * Int32Array.BYTES_PER_ELEMENT;
  if (offsetBytes > orcDictionaryPackBudget) {
    return;
  }
  const { present, nonNull } = packedPresence(input, id, count);
  if (!nonNull) {
    return;
  }
  const items = orcDictionarySize(encoding.uint(2), input.tail.readLimits);
  if ((items + 1) * Int32Array.BYTES_PER_ELEMENT > orcDictionaryPackBudget) {
    return;
  }
  const lengths = input.lengths(id, items);
  const data = input.stream(id, Stream.DictionaryData);
  if (data.byteLength > orcDictionaryPackBudget) {
    return;
  }
  const valueOffsets = dictionaryOffsets(lengths, data, items);
  const indexes = dictionaryIndexes(
    input, id, nonNull, count, items, data, valueOffsets, offsetBytes,
  );
  if (!indexes) {
    return;
  }
  const presence = present && nonNull !== count
    ? dictionaryPresence(present, count)
    : undefined;
  const dictionary: PackedUtf8 = {
    data,
    valueOffsets,
    length: items,
    nullCount: 0,
  };
  const packed = {
    dictionary,
    indexes,
    nullCount: count - nonNull,
    ...(presence && { presence }),
  };
  if (key !== undefined) {
    const bytes =
      data.byteLength +
      valueOffsets.byteLength +
      indexes.byteLength +
      (presence
        ? presence.definitions.byteLength + presence.checkpoints.byteLength
        : 0) +
      160;
    if (bytes <= orcTextCacheBudget) {
      // A small stream can be a view into a much larger file buffer.
      if (data.byteLength < data.buffer.byteLength) {
        dictionary.data = new Uint8Array(data);
      }
      orcCachedColumns.set(
        key,
        { dictionary: packed, bytes },
        { ifFits: true },
      );
    }
  }
  return packed;
}
