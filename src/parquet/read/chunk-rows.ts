import type { Row } from '../../rows/index.js';
import { IcebergError } from '../../errors.js';
import { runtimeCodeGeneration } from '../../runtime/codegen.js';
import type { RowBatch, RowBatchColumns } from '../../rows/batches.js';
import type { ColumnData } from '../types.js';
import { parquetBatchColumns } from './batch-columns.js';
import { parquetBinaryAppender, parquetBinaryCursor } from './binary-page.js';
import { parquetPointReader } from './column-page-values.js';
import { integerParquetRows } from './integer-row-selection.js';
import {
  parquetRowMaterializer,
  parquetSpanAppender,
  parquetSpans,
} from './row-materialization.js';
import type { ParquetReadColumn } from './row-materialization.js';
import { typedParquetRowCursor } from './typed-row-cursor.js';
import { directIntBatch } from './integer-columns.js';

interface DirectIntChunks {
  chunks: ReadonlyMap<string, ColumnData[]>;
  physicalNames: readonly string[];
  privateChunks: boolean;
}

function ownChunks(privateChunks: boolean | undefined) {
  if (!privateChunks) {
    return;
  }
  let unclaimed = true;
  return () => {
    const claim = unclaimed;
    unclaimed = false;
    return claim;
  };
}

export function parquetChunkRows(
  names: readonly string[],
  template: Row,
  start: number,
  end: number,
  loadColumns: () => ParquetReadColumn[],
  direct: DirectIntChunks | undefined,
): RowBatch {
  const claimOwnership = ownChunks(direct?.privateChunks);
  function materializer(columns: readonly ParquetReadColumn[]) {
    const readers = columns.map(({ field, read, pages, firstPage }) =>
      parquetPointReader(field, read, pages, firstPage, start, end),
    );
    return parquetRowMaterializer(names, readers, template);
  }
  return {
    rowCount: end - start,
    selectIntegerRows(selection, exclusions) {
      return integerParquetRows(
        loadColumns(),
        start,
        end,
        selection,
        exclusions,
      );
    },
    readRows(select) {
      const columns = loadColumns();
      if (!select && columns.length === 1) {
        const binary = parquetBinaryAppender(names[0], columns[0], start, end);
        if (binary) {
          return binary;
        }
      }
      const append = parquetSpanAppender(
        names,
        columns,
        start,
        end,
        select,
      );
      if (append) {
        return append;
      }
      const materialize = materializer(columns);
      let row = start;
      if (select) {
        return (target, capacity) => {
          while (row < end && target.length < capacity) {
            const offset = row - start;
            const visible = select(materialize(row++), offset);
            if (visible !== undefined) {
              target.push(visible);
            }
          }
          return row === end;
        };
      }
      return (target, capacity) => {
        const stop = Math.min(end, row + capacity - target.length);
        for (; row < stop; row++) {
          target.push(materialize(row));
        }
        return row === end;
      };
    },
    [Symbol.iterator]() {
      const columns = loadColumns();
      if (columns.length === 1) {
        const binary = parquetBinaryCursor(names[0], columns[0], start, end);
        if (binary) {
          return binary;
        }
      }
      if (!runtimeCodeGeneration) {
        const typed = typedParquetRowCursor(
          names, columns, template, start, end,
        );
        if (typed) {
          return typed;
        }
      }
      const nextSpan = parquetSpans(names, columns, start, end);
      let spanEnd = start;
      let materialize = nextSpan ? undefined : materializer(columns);
      let row = start;
      return {
        next(): IteratorResult<Row, unknown> {
          if (row >= end) {
            return { done: true, value: undefined };
          }
          try {
            if (nextSpan && row === spanEnd) {
              ({ end: spanEnd, materialize } = nextSpan(row));
            }
            if (!materialize) {
              throw new IcebergError(
                'INTERNAL_ERROR',
                'Missing Parquet row reader',
              );
            }
            return { done: false, value: materialize(row++) };
          } catch (error) {
            row = end;
            throw error;
          }
        },
      };
    },
    readColumns(plainNative): RowBatchColumns {
      const columns = plainNative && direct
        ? directIntBatch(
            direct.chunks, names, direct.physicalNames, start, end,
            claimOwnership,
          )
        : undefined;
      return columns ?? parquetBatchColumns(names, loadColumns(), start, end);
    },
  };
}
