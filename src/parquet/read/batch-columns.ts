import { IcebergError } from '../../errors.js';
import type { RowBatchColumns } from '../../rows/batches.js';
import { ParquetColumnCursor } from './column-batch-cursor.js';
import { checkedParquetValue } from './column-page-values.js';
import {
  excludeParquetInts,
  readSortedParquetInts,
  selectParquetIntegers,
} from './integer-column-selection.js';
import { nativeParquetColumns, type PackedColumnTypes }
  from './native-columns.js';
import type { ParquetReadColumn } from './row-materialization.js';
import { selectParquetStrings } from './string-column-selection.js';

function readSelectedValue(
  readers: readonly ((row: number) => unknown)[],
  column: number,
  row: number,
): unknown {
  const read = readers[column];
  if (!read) {
    throw new IcebergError(
      'INTERNAL_ERROR', `Missing Parquet result column ${column}`,
    );
  }
  return read(row);
}

function packedColumnTypes(
  columns: readonly ParquetReadColumn[],
): PackedColumnTypes {
  const packedInts =
    columns.length > 0 &&
    columns.every(
      ({ field, pages }) =>
        field.type === 'int' &&
        (pages?.[0]?.packedInt32
          ? !field.required
          : pages?.[0]?.columnData instanceof Int32Array ||
            (!field.required && Array.isArray(pages?.[0]?.columnData))),
    );
  const packedStrings =
    !packedInts &&
    columns.some(
      ({ field, pages }) =>
        field.type === 'string' && pages?.[0]?.packedUtf8,
    );
  const packedLists =
    !packedInts &&
    columns.some(({ pages }) => pages?.[0]?.packedUtf8List);
  const packedStructs =
    !packedInts && columns.some(({ takeStruct }) => takeStruct);
  const integerColumn =
    packedInts && columns.length === 1 ? columns[0] : undefined;
  return {
    packedInts, packedStrings, packedLists, packedStructs, integerColumn,
  };
}

export function parquetBatchColumns(
  names: readonly string[],
  columns: readonly ParquetReadColumn[],
  start: number,
  end: number,
): RowBatchColumns {
  const packedTypes = packedColumnTypes(columns);
  const { packedInts, packedStrings, packedLists, packedStructs } = packedTypes;
  const cursor = new ParquetColumnCursor(columns, start, end);
  return {
    names,
    rowCount: end - start,
    ...((packedInts || packedStrings || packedLists || packedStructs) && {
      nativeFragments: true,
    }),
    takeNativeColumns(count, buffered, excluded, missing) {
      return nativeParquetColumns(
        cursor, packedTypes, count, buffered, excluded, missing,
      );
    },
    excludeInt32(index, members) {
      return excludeParquetInts(cursor, index, members);
    },
    selectIntegers(selection, targets, count, excluded, maxMatches = count) {
      return selectParquetIntegers(
        cursor, selection, targets, count, excluded, maxMatches,
      );
    },
    takeSortedInt32(selection, count, maxMatches, ownLength) {
      return readSortedParquetInts(
        cursor, packedInts, selection, count, maxMatches, ownLength,
      );
    },
    selectStrings(selection, targets, count, excluded, maxMatches = count) {
      return selectParquetStrings(
        cursor, selection, targets, count, excluded, maxMatches,
      );
    },
    readRow(target) {
      let index = 0;
      for (const read of cursor.pointReaders()) {
        target[index++] = read(cursor.next);
      }
      cursor.next++;
    },
    readSelectedRow(target, { range, filter, projection, matches }) {
      const next = cursor.next++;
      const readers = cursor.pointReaders();
      if (range) {
        const value = readSelectedValue(readers, range.index, next);
        if (typeof value !== 'number' ||
            !(value >= range.lower && value < range.upper)) {
          return false;
        }
        target[range.index] = value;
      }
      for (const index of filter) {
        target[index] = readSelectedValue(readers, index, next);
      }
      if (!matches(target)) {
        return false;
      }
      for (const index of projection) {
        target[index] = readSelectedValue(readers, index, next);
      }
      return true;
    },
    appendTo(targets, count, excluded) {
      const { next } = cursor;
      const appends = cursor.columnAppenders();
      const limit = next + count;
      for (const [index, { field, read }] of columns.entries()) {
        const append = appends[index];
        const target = targets[index];
        if (!target) {
          throw new IcebergError(
            'INTERNAL_ERROR',
            `Missing Parquet output column ${index}`,
          );
        }
        if (append) {
          append(target, next, limit, excluded);
        } else if (excluded) {
          for (let row = next; row < limit; row++) {
            const value = checkedParquetValue(field, read(row));
            if (!excluded[row - next]) {
              target.push(value);
            }
          }
        } else {
          let destination = target.length;
          target.length += count;
          for (let row = next; row < limit; row++) {
            target[destination++] = checkedParquetValue(
              field,
              read(row),
            );
          }
        }
      }
      cursor.next = limit;
    },
  };
}
