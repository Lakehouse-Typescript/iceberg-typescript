import { requiredValue } from '../../required-value.js';
import type {
  NativeStructSlice,
  NullableInt32Slice,
} from '../../rows/batches.js';
import { IcebergError } from '../../errors.js';
import { Stream, streamKey, OrcKind } from '../schema.js';
import type { IcebergType, Field } from '../../metadata/index.js';
import type { OrcReadProjection } from '../../io/read/projection.js';
import { ownBinaryValues, packBinaryValues }
  from '../../io/read/binary-cache.js';
import type { PackedUtf8 } from '../../rows/packed-utf8.js';
import { packUtf8 } from '../../rows/packed-utf8.js';
import { orcTypeAt } from './file-tail.js';
import {
  orcCachedColumns,
  cachedOrcText,
  orcBinaryCacheBudget,
  alignOrcStructText,
  packOrcDictionary,
  alignOrcStructInts,
  sliceOrcValidity,
  orcTextSlice,
} from './column-cache.js';
import type { OrcColumnStreams } from './column-streams.js';
import { packedText } from './packed-text.js';

export type ReadOrcColumn = (
  id: number,
  type: IcebergType,
  count: number,
  projection: OrcReadProjection,
) => unknown[];

export function cachedColumn(
  input: OrcColumnStreams,
  readColumn: ReadOrcColumn,
  id: number,
  type: IcebergType,
  count: number,
  projection: OrcReadProjection,
): readonly unknown[] | Int32Array {
  const key = input.columnCacheKey;
  if (
    key === undefined ||
    (type !== 'int' && type !== 'string' && type !== 'binary')
  ) {
    if (type === 'int') {
      const packed = input.exactIntColumn(id, count);
      if (packed) {
        return packed;
      }
    }
    return readColumn(id, type, count, projection);
  }
  const columnKey = key + '/' + id + '/' + count + '/' + type;
  const cached = orcCachedColumns.get(columnKey);
  if (cached && 'values' in cached) {
    return cached.values;
  }
  if (cached && 'binary' in cached) {
    return ownBinaryValues(cached.binary);
  }
  if (type === 'int') {
    const packed = input.exactIntColumn(id, count);
    if (packed) {
      orcCachedColumns.set(columnKey, {
        values: packed,
        bytes: packed.byteLength + 64,
      });
      return packed;
    }
  }
  const values = readColumn(id, type, count, projection);
  if (type === 'string') {
    const text = cachedOrcText(values, input.dictionaries?.get(id));
    if (text) {
      orcCachedColumns.set(columnKey, text, { ifFits: true });
    }
    return values;
  }
  if (type === 'binary') {
    const binary = packBinaryValues(values, orcBinaryCacheBudget - 160);
    if (binary) {
      orcCachedColumns.set(
        columnKey,
        { binary: binary.packed, bytes: binary.bytes + 160 },
        { ifFits: true },
      );
    }
    return values;
  }
  if (
    !input.streams.has(streamKey(id, Stream.Present)) &&
    values.every((value) => typeof value === 'number') &&
    values.every((value) => (value | 0) === value)
  ) {
    const packed = Int32Array.from(values);
    orcCachedColumns.set(columnKey, {
      values: packed,
      bytes: packed.byteLength + 64,
    });
    return packed;
  }
  orcCachedColumns.set(columnKey, { values, bytes: values.length * 8 + 32 });
  return values;
}

export function packedStruct(
  input: OrcColumnStreams,
  readColumn: ReadOrcColumn,
  id: number,
  field: Field,
  count: number,
  projection: OrcReadProjection,
): ((start: number, end: number) => NativeStructSlice) | undefined {
  const target = field.type;
  if (
    typeof target === 'string' ||
    target.type !== 'struct' ||
    !target.fields.length ||
    input.tail.encryption ||
    input.seeks ||
    orcTypeAt(input.tail.types, id).kind !== OrcKind.Struct
  ) {
    return;
  }
  const children = input.structColumns(id);
  const fields: { field: Field; id: number }[] = [];
  for (const child of target.fields) {
    const column = children.get(child.id);
    if (
      column === undefined ||
      (child.type !== 'int' && child.type !== 'string')
    ) {
      return;
    }
    fields.push({ field: child, id: column });
  }
  const parents = input.streams.has(streamKey(id, Stream.Present))
    ? input.bits(id, Stream.Present, count)
    : undefined;
  const bitmap = parents ? new Uint8Array(Math.ceil(count / 8)) : undefined;
  let present = count;
  if (parents && bitmap) {
    present = 0;
    for (let row = 0; row < count; row++) {
      if (!parents[row]) {
        continue;
      }
      const slot = row >>> 3;
      bitmap[slot] = requiredValue(
        bitmap[slot],
        "packedStruct bitmap byte",
      ) | (1 << (row & 7));
      present++;
    }
  }
  if (field.required && present !== count) {
    throw new IcebergError(
      'CORRUPT_DATA',
      `Missing required field ${field.name} (ID ${field.id})`,
    );
  }
  const parts = fields.map(
    ({ field: child, id: column }): PackedUtf8 | NullableInt32Slice => {
      const text =
        child.type === 'string'
          ? packedText(input, column, present)
          : undefined;
      if (text) {
        if (child.required && text.nullCount) {
          throw new IcebergError(
            'CORRUPT_DATA',
            `Missing required field ${child.name} (ID ${child.id})`,
          );
        }
        return alignOrcStructText(
          'indexes' in text ? packOrcDictionary(text, 0, present) : text,
          parents,
          count,
        );
      }
      const values = cachedColumn(
        input,
        readColumn,
        column,
        child.type,
        present,
        projection,
      );
      if (
        child.required &&
        input.streams.has(streamKey(column, Stream.Present)) &&
        values.some((value) => value == null)
      ) {
        throw new IcebergError(
          'CORRUPT_DATA',
          `Missing required field ${child.name} (ID ${child.id})`,
        );
      }
      if (child.type === 'string') {
        if (values instanceof Int32Array) {
          throw new IcebergError('CORRUPT_DATA', 'Expected ORC strings');
        }
        return alignOrcStructText(
          packUtf8(values, child.name),
          parents,
          count,
        );
      }
      return alignOrcStructInts(values, parents, count);
    },
  );
  return (start, end) => ({
    length: end - start,
    ...sliceOrcValidity(bitmap, start, end),
    struct: parts.map((part) =>
      'valueOffsets' in part
        ? orcTextSlice(part, start, end)
        : {
            length: end - start,
            intValues: part.intValues.subarray(start, end),
            ...sliceOrcValidity(part.nullBitmap, start, end),
          },
    ),
  });
}
