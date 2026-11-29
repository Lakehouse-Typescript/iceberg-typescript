import type { IcebergType } from '../../metadata/index.js';
import type { ColumnData as ParquetChunk } from '../types.js';
import { canonicalParquetSpan, parquetPageAt } from './column-page-values.js';

export type ParquetColumnAppender = (
  target: unknown[],
  start: number,
  end: number,
  excluded?: Uint8Array,
) => void;

export function nativeParquetAppender(
  type: IcebergType,
  pages: readonly ParquetChunk[],
  start: number,
  end: number,
  firstPage: number,
  allowNull = false,
): ParquetColumnAppender | undefined {
  if (
    !canonicalParquetSpan(
      type,
      pages,
      start,
      end,
      firstPage,
      allowNull ? 'nullable' : 'required',
    )
  ) {
    return;
  }
  let index = firstPage;
  return (target, start, end, excluded) => {
    let destination = target.length;
    if (!excluded) {
      target.length += end - start;
    }
    for (let row = start; row < end;) {
      let page = parquetPageAt(pages, index);
      while (page.rowEnd <= row) {
        page = parquetPageAt(pages, ++index);
      }
      const { rowStart, rowEnd, columnData } = page;
      const limit = Math.min(end, rowEnd);
      if (excluded) {
        for (; row < limit; row++) {
          if (!excluded[row - start]) {
            target.push(columnData[row - rowStart]);
          }
        }
      } else {
        for (let offset = row - rowStart; offset < limit - rowStart; offset++) {
          target[destination++] = columnData[offset];
        }
        row = limit;
      }
    }
  };
}
