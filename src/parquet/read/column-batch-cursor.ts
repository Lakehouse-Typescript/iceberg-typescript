import { parquetPointReader } from './column-page-values.js';
import { IcebergError } from '../../errors.js';
import { nativeParquetAppender } from './native-column-appender.js';
import type { ParquetColumnAppender } from './native-column-appender.js';
import type { ParquetReadColumn } from './row-materialization.js';

export class ParquetColumnCursor {
  next: number;
  canSelectStrings: boolean | undefined;
  private appenders: (ParquetColumnAppender | undefined)[] | undefined;
  private readers: ((row: number) => unknown)[] | undefined;

  constructor(
    readonly columns: readonly ParquetReadColumn[],
    readonly start: number,
    readonly end: number,
  ) {
    this.next = start;
  }

  columnAppenders(): readonly (ParquetColumnAppender | undefined)[] {
    const { columns, start, end } = this;
    return (this.appenders ??= columns.map(({ field, pages, firstPage }) =>
      pages
        ? nativeParquetAppender(
            field.type, pages, start, end, firstPage, !field.required,
          )
        : undefined,
    ));
  }

  pointReaders(): readonly ((row: number) => unknown)[] {
    const { columns, start, end } = this;
    return (this.readers ??= columns.map(
      ({ field, read, pages, firstPage }) =>
        parquetPointReader(field, read, pages, firstPage, start, end),
    ));
  }

  appendPoints(
    outputs: readonly number[],
    targets: readonly unknown[][],
    positions: readonly number[] | undefined,
    matched = positions?.length ?? 0,
  ): void {
    if (!positions?.length) {
      return;
    }
    const appenders = this.columnAppenders();
    let readers: readonly ((row: number) => unknown)[] | undefined;
    for (const [output, target] of targets.entries()) {
      const index = outputs[output];
      const append = index === undefined ? undefined : appenders[index];
      if (append) {
        append.appendPositions(target, positions, matched);
        continue;
      }
      readers ??= this.pointReaders();
      const read = index === undefined ? undefined : readers[index];
      if (!read) {
        throw new IcebergError(
          'INTERNAL_ERROR',
          `Missing Parquet column reader for output ${output}`,
        );
      }
      for (let position = 0; position < matched; position++) {
        const row = positions[position];
        if (row === undefined) {
          throw new IcebergError(
            'INTERNAL_ERROR',
            `Missing Parquet row for output ${output}`,
          );
        }
        target.push(read(row));
      }
    }
  }
}
