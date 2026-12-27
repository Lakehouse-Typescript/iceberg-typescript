import type { PositionSet } from '../../deletes/position-set.js';
import {
  positionDeletePathField, positionDeletePositionField,
} from '../../metadata/schema/columns.js';
import type { ParquetColumnBatch }
  from '../../parquet/write/column/prepare-batch.js';
import { primitiveValue } from '../../values/primitive.js';

/** Payload-free v2 deletes, sorted by path and then by signed long position. */
export class PositionDeleteColumns implements ParquetColumnBatch {
  private constructor(
    private readonly paths: string[],
    private readonly positions: BigInt64Array,
  ) {}

  static fromSorted(
    entries: readonly [string, PositionSet][],
  ): PositionDeleteColumns {
    const count = entries.reduce((sum, [, values]) => sum + values.size, 0);
    const paths = new Array<string>(count);
    const positions = new BigInt64Array(count);
    let offset = 0;
    for (const [path, values] of entries) {
      paths.fill(primitiveValue('string', path), offset, offset + values.size);
      // PositionSet has already checked the signed 64-bit range.
      for (const position of values) {
        positions[offset++] = position;
      }
    }
    return new PositionDeleteColumns(paths, positions);
  }

  get length(): number {
    return this.positions.length;
  }

  at(index: number) {
    const path = this.paths.at(index);
    const pos = this.positions.at(index);
    if (path !== undefined && pos !== undefined) {
      return { file_path: path, pos };
    }
  }

  slice(start: number, end: number): PositionDeleteColumns {
    return new PositionDeleteColumns(
      this.paths.slice(start, end),
      this.positions.subarray(start, end),
    );
  }

  physicalColumns() {
    return [
      { field: positionDeletePathField, data: this.paths },
      { field: positionDeletePositionField, data: this.positions },
    ];
  }
}
