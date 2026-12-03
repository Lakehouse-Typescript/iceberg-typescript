import { requiredValue } from '../../../required-value.js';
import { parquetPointReader } from './page-values.js';
import { nativeParquetAppender } from './native-appender.js';
import type { ParquetColumnAppender } from './native-appender.js';
import type { ParquetReadColumn } from '../values/rows.js';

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
      const index = requiredValue(
        outputs[output],
        "appendPoints outputs field",
      );
      const append = appenders[index];
      if (append) {
        append.appendPositions(target, positions, matched);
        continue;
      }
      readers ??= this.pointReaders();
      const read = requiredValue(readers[index], "appendPoints readers reader");
      for (let position = 0; position < matched; position++) {
        const row = requiredValue(
          positions[position],
          "appendPoints positions position",
        );
        target.push(read(row));
      }
    }
  }
}
