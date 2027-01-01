import { requiredValue } from '../../required-value.js';
import { IcebergError } from '../../errors.js';
import type { LongLike } from '../../metadata/index.js';
import type { Row } from '../../rows/index.js';
import type { NativeColumnPart } from '../../rows/batches.js';
import { appendColumnRange } from '../../rows/column-range.js';
import { checkBatchSize, ScanRowLimit } from '../planning/options.js';

export interface ColumnBatch<TRow extends object = Row> {
  readonly rowCount: number;
  readonly columns: {
    readonly [Name in keyof TRow]: readonly Required<TRow>[Name][];
  };
}

interface SegmentedColumn {
  readonly length: number;
  readonly parts: readonly NativeColumnPart[];
}

type ColumnValues = NativeColumnPart | SegmentedColumn;

export interface NativeColumnBatch extends Omit<ColumnBatch, 'columns'> {
  readonly columns: Readonly<Record<string, ColumnValues>>;
}

export interface BufferedColumn {
  name: string;
  values: unknown[];
  parts: NativeColumnPart[] | undefined;
}

export class ColumnBatchBuffer {
  fields: BufferedColumn[] | undefined;
  rowCount = 0;
  private readonly limit: ScanRowLimit;
  capacity: number;
  private readonly byName = new Map<string, BufferedColumn>();

  constructor(
    private readonly batchSize: number,
    limit: LongLike | undefined,
  ) {
    checkBatchSize(batchSize);
    this.limit = new ScanRowLimit(limit);
    this.capacity = Math.min(batchSize, this.remaining);
  }

  get remaining(): number {
    return this.limit.remaining;
  }

  initialize(names: readonly string[]): BufferedColumn[] {
    this.fields = names.map((name) => {
      const column: BufferedColumn = { name, values: [], parts: undefined };
      this.byName.set(name, column);
      return column;
    });
    return this.fields;
  }

  orderFor(names: readonly string[]): BufferedColumn[] {
    return names.map((name) => {
      const column = this.byName.get(name);
      if (!column) {
        throw new IcebergError(
          'INTERNAL_ERROR',
          `Unexpected scan result column ${name}`,
        );
      }
      return column;
    });
  }

  flush(
    layout: readonly BufferedColumn[],
    ready?: readonly ColumnValues[],
  ): NativeColumnBatch {
    const rowCount = this.rowCount;
    const columns = Object.fromEntries(
      layout.map((column, index): [string, ColumnValues] => {
        if (column.parts) {
          if (column.values.length) {
            column.parts.push(column.values);
          }
          return [column.name, { length: rowCount, parts: column.parts }];
        }
        return [column.name, ready?.[index] ?? column.values];
      }),
    );
    this.limit.consume(rowCount);
    this.capacity = Math.min(this.batchSize, this.remaining);
    this.rowCount = 0;
    for (const column of layout) {
      column.values = [];
      column.parts = undefined;
    }
    return { rowCount, columns };
  }

  appendNativeBatch(
    layout: readonly BufferedColumn[],
    order: readonly BufferedColumn[],
    native: readonly NativeColumnPart[],
    visible: number,
  ): NativeColumnBatch | undefined {
    if (this.rowCount === 0 && visible === this.capacity) {
      this.rowCount = visible;
      return this.flush(order, native);
    }
    this.appendNative(order, native);
    this.rowCount += visible;
    if (this.rowCount === this.capacity) {
      return this.flush(layout);
    }
  }

  private appendNative(
    order: readonly BufferedColumn[],
    native: readonly NativeColumnPart[],
  ): void {
    for (const [index, column] of order.entries()) {
      const values = requiredValue(
        native[index],
        "appendNative native element",
      );
      if (Array.isArray(values)) {
        const decoded: readonly unknown[] = values;
        appendColumnRange(column.values, decoded, 0, decoded.length);
      } else {
        const parts = (column.parts ??= []);
        if (column.values.length) {
          parts.push(column.values);
          column.values = [];
        }
        parts.push(values);
      }
    }
  }
}
