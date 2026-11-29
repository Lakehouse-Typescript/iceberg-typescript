import type { ExcludedRows, MissingNativeColumn, NativeColumnPart }
  from '../../rows/batches.js';
import type { ColumnData as ParquetChunk } from '../types.js';
import type { ParquetColumnCursor } from './column-batch-cursor.js';
import { checkedParquetValue, firstParquetPage } from './column-page-values.js';
import { takeNullableParquetInts, takeParquetInts } from './integer-columns.js';
import { nativeParquetAppender } from './native-column-appender.js';
import type { ParquetReadColumn } from './row-materialization.js';
import {
  copyParquetUtf8,
  copyParquetUtf8List,
  visibleUtf8,
} from './text-columns.js';

export interface PackedColumnTypes {
  packedInts: boolean;
  packedStrings: boolean;
  packedLists: boolean;
  packedStructs: boolean;
  integerColumn: ParquetReadColumn | undefined;
}

function maskNativeColumns(
  native: readonly (NativeColumnPart | undefined)[],
  excluded: ExcludedRows,
): NativeColumnPart[] | undefined {
  if (!native.every((values) => values !== undefined)) {
    return;
  }
  return native.map((values) => {
    if (values instanceof Int32Array) {
      return {
        selectedInt32: values,
        mask: excluded.mask,
        length: values.length - excluded.count,
      };
    }
    if ('spans' in values) {
      return visibleUtf8(values, excluded);
    }
    return values;
  });
}

function readNativeInts(
  pages: readonly ParquetChunk[],
  required: boolean,
  start: number,
  end: number,
  buffered: boolean,
  excluded?: ExcludedRows,
) {
  return takeParquetInts(pages, start, end, buffered || !!excluded) ??
    (required
      ? undefined
      : takeNullableParquetInts(pages, start, end, buffered, excluded));
}

export function nativeParquetColumns(
  cursor: ParquetColumnCursor,
  packedTypes: PackedColumnTypes,
  count: number,
  buffered: boolean,
  excluded: ExcludedRows | undefined,
  missing: MissingNativeColumn | undefined,
): NativeColumnPart[] | undefined {
  const { columns, next } = cursor;
  const {
    packedInts, packedStrings, packedLists, packedStructs, integerColumn,
  } = packedTypes;
  const limit = next + count;
  if (integerColumn?.pages && !excluded) {
    const { field, pages } = integerColumn;
    const values = readNativeInts(pages, field.required, next, limit, buffered);
    if (!values) {
      return;
    }
    cursor.next = limit;
    return [values];
  }
  const strings = packedStrings
    ? columns.map(({ field, pages }) =>
        field.type === 'string' && pages
          ? copyParquetUtf8(pages, next, limit, field.required)
          : undefined,
      )
    : undefined;
  const lists =
    packedLists && !excluded
      ? columns.map(({ field, pages }) =>
          pages
            ? copyParquetUtf8List(field, pages, next, limit)
            : undefined,
        )
      : undefined;
  const structs =
    packedStructs && !excluded
      ? columns.map(({ takeStruct }) => takeStruct?.(next, limit))
      : undefined;
  const packed =
    (strings?.some(Boolean) ||
      lists?.some(Boolean) ||
      structs?.some(Boolean)) ??
    false;
  if (!packed && buffered && !packedInts) {
    return;
  }
  const native = columns.map(
    ({ field, pages, missing: absent }, index) =>
      structs?.[index] ??
      lists?.[index] ??
      strings?.[index] ??
      (field.type === 'int' && pages
        ? readNativeInts(pages, field.required, next, limit, buffered, excluded)
        : undefined) ??
      (absent ? missing?.(index) : undefined),
  );
  if (excluded) {
    const output = maskNativeColumns(native, excluded);
    if (output) {
      cursor.next = limit;
    }
    return output;
  }
  if (
    buffered && !packed
      ? native.includes(undefined)
      : !native.some(Boolean)
  ) {
    return;
  }
  const append = packed ? undefined : cursor.columnAppenders();
  const output = columns.map(({ field, read, pages }, index) => {
    const values = native[index];
    if (values) {
      return values;
    }
    const fill = append
      ? append[index]
      : pages &&
        nativeParquetAppender(
          field.type,
          pages,
          next,
          limit,
          firstParquetPage(pages, next),
          !field.required,
        );
    const fallback: unknown[] = [];
    if (fill) {
      fill(fallback, next, limit);
    } else {
      for (let row = next; row < limit; row++) {
        fallback.push(checkedParquetValue(field, read(row)));
      }
    }
    return fallback;
  });
  cursor.next = limit;
  return output;
}
