import { requiredValue } from '../../../required-value.js';
import type { Row } from '../../../rows/index.js';
import type { ParquetReadColumn } from './rows.js';

interface ColumnWindow {
  values: Int32Array | BigInt64Array;
  offset: number;
}

type Cursor = Iterator<Row, unknown, unknown>;
function columnWindow(
  column: ParquetReadColumn, start: number, end: number,
): ColumnWindow | undefined {
  const { type } = column.field;
  if ((type !== 'int' && type !== 'long') || !column.pages) {
    return;
  }
  const page = column.pages[column.firstPage];
  if (!page || page.rowStart > start || page.rowEnd < end || page.hasNulls ||
    page.packedInt32) {
    return;
  }
  const values = page.columnData;
  if (values.length !== page.rowEnd - page.rowStart) {
    return;
  }
  if (
    (type === 'int' && values instanceof Int32Array) ||
    (type === 'long' && values instanceof BigInt64Array)
  ) {
    return { values, offset: start - page.rowStart };
  }
}

export function typedParquetRowCursor(
  names: readonly string[],
  columns: readonly ParquetReadColumn[],
  template: Row,
  start: number,
  end: number,
): Cursor | undefined {
  if (start >= end || columns.length > 2 || names.length !== columns.length) {
    return;
  }
  const [first, second] = columns;
  const [leftName, rightName] = names;
  const left = first && columnWindow(first, start, end);
  const right = second && columnWindow(second, start, end);
  if (!left || leftName === undefined ||
    (second && (rightName === undefined || !right))) {
    return;
  }
  let offset = left.offset;
  const limit = offset + end - start;
  const values = left.values;
  if (right) {
    let other = right.offset;
    const secondValues = right.values;
    return {
      next() {
        if (offset === limit) {
          return { done: true, value: undefined };
        }
        const row = { ...template };
        row[leftName] = values[offset++];
        row[requiredValue(
          rightName,
          "next rightName value",
        )] = secondValues[other++];
        return { done: false, value: row };
      },
    };
  }
  return {
    next() {
      if (offset === limit) {
        return { done: true, value: undefined };
      }
      const row = { ...template };
      row[leftName] = values[offset++];
      return { done: false, value: row };
    },
  };
}
