import type { Row } from '../../rows/index.js';
import { IcebergError } from '../../errors.js';
import type { ColumnData } from '../types.js';
import type { RowBatchAppender } from '../../rows/batches.js';
import type { ParquetReadColumn } from './row-materialization.js';
import { runtimeCodeGeneration } from '../../runtime/codegen.js';
import { maxGeneratedParquetKeyLength } from './codegen-limits.js';

type AppendBinary = (
  target: Row[], buffer: ArrayBufferLike, offset: number,
  width: number, count: number,
) => void;
const binaryRowFactories = new Map<string, AppendBinary>();

function binaryRowFactory(name: string): AppendBinary {
  const known = binaryRowFactories.get(name);
  if (known) {
    return known;
  }
  const template = { [name]: null };
  let append: AppendBinary = (target, buffer, offset, width, count) => {
    const stride = width + 4;
    for (let index = 0; index < count; index++, offset += stride) {
      const row: Row = { ...template };
      row[name] = new Uint8Array(buffer, offset, width);
      target.push(row);
    }
  };
  if (runtimeCodeGeneration && name.length <= maxGeneratedParquetKeyLength) {
    try {
      const key = name === '__proto__' ? '["__proto__"]' : JSON.stringify(name);
      const generate = new Function(
        'target', 'buffer', 'offset', 'width', 'count',
        'const stride = width + 4;' +
        'let row = target.length; const end = row + count;' +
        'target.length = end;' +
        'for(; row<end; row++,offset+=stride) target[row] = {' +
        key + ':new Uint8Array(buffer,offset,width)};',
      );
      append = (target, buffer, offset, width, count) => {
        generate(target, buffer, offset, width, count);
      };
    } catch (error) {
      if (!(error instanceof EvalError)) {
        throw error;
      }
    }
  }
  if (name.length <= maxGeneratedParquetKeyLength) {
    const first = binaryRowFactories.keys().next();
    if (binaryRowFactories.size === 64 && !first.done) {
      binaryRowFactories.delete(first.value);
    }
    binaryRowFactories.set(name, append);
  }
  return append;
}

export interface UniformBinaryPage {
  readonly bytes: Uint8Array;
  readonly width: number;
}

export function uniformBinaryWidth(
  bytes: Uint8Array, count: number,
): number | undefined {
  const stride = bytes.length / count;
  if (count < 64 || stride < 4 || !Number.isInteger(stride)) {
    return;
  }
  const width = stride - 4;
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  let offset = 0;
  const full = bytes.length - 4 * stride;
  for (; offset <= full; offset += 4 * stride) {
    if (view.getUint32(offset, true) !== width ||
        view.getUint32(offset + stride, true) !== width ||
        view.getUint32(offset + 2 * stride, true) !== width ||
        view.getUint32(offset + 3 * stride, true) !== width) {
      return;
    }
  }
  for (; offset < bytes.length; offset += stride) {
    if (view.getUint32(offset, true) !== width) {
      return;
    }
  }
  return width;
}

export function parquetUniformBinaryChunk(
  columnName: string,
  rowStart: number,
  rowEnd: number,
  uniformBinary: UniformBinaryPage,
): ColumnData {
  let values: Uint8Array[] | undefined;
  return {
    columnName, rowStart, rowEnd, uniformBinary,
    get columnData() {
      if (!values) {
        const { bytes, width } = uniformBinary;
        const { buffer, byteOffset } = bytes;
        const stride = width + 4;
        const length = rowEnd - rowStart;
        values = new Array<Uint8Array>(length);
        let offset = byteOffset + 4;
        for (let index = 0; index < length; index++, offset += stride) {
          values[index] = new Uint8Array(buffer, offset, width);
        }
      }
      return values;
    },
  };
}

type BinaryChunk = Pick<ColumnData, 'rowStart' | 'rowEnd'> & {
  uniformBinary: UniformBinaryPage;
};

function uniformBinarySpans(
  pages: readonly ColumnData[], first: number, start: number, end: number,
): BinaryChunk[] | undefined {
  const spans: BinaryChunk[] = [];
  let covered = start;
  for (let index = first; covered < end; index++) {
    const page = pages[index];
    if (!page?.uniformBinary || page.rowStart > covered ||
      page.rowEnd <= covered) {
      return;
    }
    const { rowStart, rowEnd, uniformBinary } = page;
    spans.push({ rowStart, rowEnd, uniformBinary });
    covered = page.rowEnd;
  }
  return spans;
}

export function parquetBinaryCursor(
  name: string | undefined,
  column: ParquetReadColumn | undefined,
  start: number,
  end: number,
): Iterator<Row, unknown, unknown> | undefined {
  if (name === undefined || column?.field.type !== 'binary' || !column.pages) {
    return;
  }
  const pages = uniformBinarySpans(column.pages, column.firstPage, start, end);
  const first = pages?.[0];
  if (!pages || !first) {
    return;
  }
  let row = start;
  let index = 0;
  let page = first;
  let { width, bytes } = page.uniformBinary;
  let stride = width + 4;
  let offset = bytes.byteOffset + (start - page.rowStart) * stride + 4;
  return {
    next() {
      if (row === end) {
        return { done: true, value: undefined };
      }
      if (row === page.rowEnd) {
        const next = pages[++index];
        if (!next) {
          throw new IcebergError('INTERNAL_ERROR', 'Missing binary page span');
        }
        page = next;
        ({ width, bytes } = page.uniformBinary);
        stride = width + 4;
        offset = bytes.byteOffset + (row - page.rowStart) * stride + 4;
      }
      const value = { [name]: new Uint8Array(bytes.buffer, offset, width) };
      row++;
      offset += stride;
      return { done: false, value };
    },
  };
}

export function parquetBinaryAppender(
  name: string | undefined,
  column: ParquetReadColumn | undefined,
  start: number,
  end: number,
): RowBatchAppender | undefined {
  if (name === undefined || column?.field.type !== 'binary' || !column.pages) {
    return;
  }
  return parquetBinaryPagesAppender(
    name, column.pages, column.firstPage, start, end,
  );
}

export function parquetBinaryPagesAppender(
  name: string, pages: readonly ColumnData[], firstPage: number,
  start: number, end: number,
): RowBatchAppender | undefined {
  const spans = uniformBinarySpans(pages, firstPage, start, end);
  if (!spans) {
    return;
  }
  const append = binaryRowFactory(name);
  let row = start;
  let index = 0;
  return (target, capacity) => {
    while (row < end && target.length < capacity) {
      const page = spans[index];
      if (!page) {
        throw new IcebergError('INTERNAL_ERROR', 'Missing binary page span');
      }
      const { bytes, width } = page.uniformBinary;
      const { buffer, byteOffset } = bytes;
      const stride = width + 4;
      const stop = Math.min(page.rowEnd, end, row + capacity - target.length);
      const offset = byteOffset + (row - page.rowStart) * stride + 4;
      append(target, buffer, offset, width, stop - row);
      row = stop;
      if (row === page.rowEnd) {
        index++;
      }
    }
    return row === end;
  };
}
