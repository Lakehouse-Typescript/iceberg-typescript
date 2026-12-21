import type { LineageFields } from '../../metadata/schema/schema.js';
import { requiredValue } from '../../required-value.js';
import type { Row } from '../../rows/index.js';
import type { ScanSourceTask } from '../planning/index.js';
import type { EqualityDelete } from '../delete-files/equality.js';
import { projectRow } from '../output/index.js';
import { IcebergError } from '../../errors.js';
import type {
  ColumnExclusions,
  ExcludedRows,
  RowBatch,
  RowBatchSelector,
  RowBatchColumns,
  RewriteColumns,
} from '../../rows/batches.js';
import type { ScanOutput } from '../output/index.js';
import { visibleRows } from '../../rows/batches.js';
import { asLong } from '../../metadata/index.js';
import type { TaskRead, ScanContext } from './types.js';

function isEqualityDeleted(
  row: Row,
  deletes: readonly EqualityDelete[],
): boolean {
  for (const deletion of deletes) {
    if (deletion.matches(row)) {
      return true;
    }
  }
  return false;
}

/**
 * Applies one task's deletes, predicates, lineage, and read restrictions to the
 * batches its reader yields,
 * and tracks file positions. rowsFromTasks yields the results, so these methods
 * stay synchronous except
 * for fetching a missing data sequence number.
 */
export class TaskRows<T, Task extends ScanSourceTask> {
  /**
   * File position of the row most recently passed to `accept` , or 0 when
   * positions are not tracked.
   */
  rowPosition = 0n;
  /**
   * Rows decoded without tracking their positions, for the final row count
   * check.
   */
  private decodedRows = 0;
  private batchStart = 0n;
  private streamedMask: Uint8Array | undefined;
  private dataSequence: bigint | undefined;
  private readonly firstRowId: bigint | null | undefined;
  /**
   * Row batch selection: deletes, residual, predicate, and projection.
   * Undefined when rows pass unchanged.
   */
  private readonly selectRow:
    | ((row: Row) => Row | undefined)
    | undefined;
  private readonly metadataValues:
    | ((position: bigint, deleted: boolean) => Row)
    | undefined;

  constructor(
    private readonly read: TaskRead<T, Task>,
    private readonly scan: ScanContext<T, Task>,
    private readonly outputLineage: LineageFields | undefined,
    private readonly sequenceFor:
      ((task: Task) => Promise<bigint | undefined>) | undefined,
  ) {
    const {
      deletes: { equalityDeletes }, residual, predicate, alreadyProjected,
    } = read;
    const { projection } = scan;
    this.metadataValues = scan.metadataColumns?.values(read.task);
    this.firstRowId = read.task.file.firstRowId;
    this.dataSequence = read.task.dataSequenceNumber;
    this.selectRow =
      scan.output.rowBatches?.enabled &&
      (equalityDeletes.length || residual || predicate || !alreadyProjected)
        ? (row) => {
            if (
              (equalityDeletes.length &&
                isEqualityDeleted(row, equalityDeletes)) ||
              (residual && residual.evaluate(row) !== true) ||
              (predicate && predicate.evaluate(row) !== true)
            ) {
              return;
            }
            return alreadyProjected ? row : projectRow(row, projection);
          }
        : undefined;
  }

  countMatching(
    length: number,
    exclusions: ColumnExclusions | undefined,
  ): void {
    const { position } = this.read;
    const { output, signal } = this.scan;
    if (!output.countFile) {
      throw new IcebergError(
        'INTERNAL_ERROR',
        'Scan output cannot accept a batch row count',
      );
    }
    output.countFile(
      BigInt(
        length - deletedRowCount(exclusions, length, signal),
      ),
    );
    position.row += BigInt(length);
  }

  /**
   * Starts a batch and returns its position-deleted rows, indexed from the
   * batch's first row.
   */
  startBatch(streamed?: ExcludedRows): ColumnExclusions | undefined {
    const { deletes: { deleteMask }, position } = this.read;
    const start = (this.batchStart = position.row);
    this.streamedMask = streamed?.mask;
    if (!streamed) {
      return deleteMask &&
        ((offset, count) => deleteMask(start + BigInt(offset), count));
    }
    return (offset, length) => {
      const cached = deleteMask?.(start + BigInt(offset), length);
      const mask = streamed.mask.subarray(offset, offset + length);
      if (!cached && offset === 0 && length === streamed.mask.length) {
        return streamed;
      }
      let count = 0;
      const combined = cached ? mask.slice() : mask;
      for (let i = 0; i < length; i++) {
        const excluded = requiredValue(
          mask[i],
          "startBatch mask element",
        ) | (cached?.mask[i] ?? 0);
        if (excluded) {
          count++;
          if (cached) {
            combined[i] = 1;
          }
        }
      }
      return count ? { mask: combined, count } : undefined;
    };
  }

  skip(rows: number): void {
    if (this.read.trackPositions) {
      this.read.position.row += BigInt(rows);
    } else {
      this.decodedRows += rows;
    }
  }

  /**
   * Wraps a row batch so that reading it applies selection and lineage, or
   * returns undefined for an empty batch.
   */
  selectBatch(
    batch: RowBatch,
    rowCount: number,
    exclusions: ColumnExclusions | undefined,
    rowBatches: NonNullable<ScanOutput<T, Task>['rowBatches']>,
  ): RowBatch | undefined {
    this.skip(rowCount);
    if (rowCount === 0) {
      return;
    }
    const selection = this.read.selection?.integers;
    if (selection) {
      const selected = batch.selectIntegerRows?.(selection, exclusions);
      if (selected) {
        return selected;
      }
    }
    // Row batches require each lineage task's data sequence number up front, so
    // it cannot change later.
    return selectBatchRows(batch, rowCount, {
      task: this.read.task,
      map: rowBatches.map,
      rewriteColumns: rowBatches.rewriteColumns === true,
      positioned: this.scan.output.positioned === true,
      exclusions,
      selectRow: this.selectRow,
      readLineage: this.read.readLineage,
      outputLineage: this.outputLineage,
      firstRowId: this.firstRowId,
      firstPosition: this.batchStart,
      dataSequence: this.dataSequence,
      snapshotTimestamp: this.read.task.snapshotTimestamp,
    });
  }

  /**
   * Records the row's position and applies deletes, the residual, read
   * restrictions, and the user predicate.
   * Returns the row as the caller may see it, or undefined when the row is not
   * visible.
   */
  accept(row: Row): Row | undefined {
    const {
      deletes: { positionDeletes, equalityDeletes },
      residual,
      predicate,
      trackPositions,
      position,
    } = this.read;
    const { restrictions, options, schema, metadataColumns } = this.scan;
    let rowPosition = 0n;
    if (trackPositions) {
      rowPosition = position.row++;
    } else {
      this.decodedRows++;
    }
    this.rowPosition = rowPosition;
    const deleted =
      this.streamedMask?.[Number(rowPosition - this.batchStart)] === 1 ||
      // Skip the callback allocation when there are no position deletes.
      // oxlint-disable-next-line unicorn/no-useless-length-check
      (positionDeletes.length > 0 &&
        positionDeletes.some((set) => set.has(rowPosition))) ||
      (equalityDeletes.length > 0 && isEqualityDeleted(row, equalityDeletes));
    if (deleted && !metadataColumns?.includesDeleted) {
      return;
    }
    if (
      (residual && residual.evaluate(row) !== true) ||
      (restrictions && !restrictions.accepts(row))
    ) {
      return;
    }
    // The user predicate and filter callback see the row as restricted for this
    // caller.
    let visible = restrictions
      ? restrictions.project(
          options.filter ? projectRow(row, schema.fields) : row,
        )
      : row;
    if (this.metadataValues) {
      visible = { ...visible, ...this.metadataValues(rowPosition, deleted) };
    }
    if (
      predicate &&
      !metadataColumns?.lineageFields.length &&
      predicate.evaluate(visible) !== true
    ) {
      return;
    }
    return visible;
  }

  needsDataSequence(row: Row): boolean {
    const { readLineage } = this.read;
    return (
      readLineage !== undefined &&
      this.firstRowId != null &&
      this.dataSequence === undefined &&
      row[readLineage[1].name] == null &&
      (this.scan.options.lineage === true ||
        this.scan.metadataColumns?.lineageFields.some(
          (field) => field.id === readLineage[1].id,
        ) === true)
    );
  }

  async loadDataSequence(): Promise<void> {
    if (this.sequenceFor) {
      this.dataSequence = await this.sequenceFor(this.read.task);
    }
    if (this.dataSequence === undefined) {
      throw new IcebergError(
        'INVALID_RESPONSE',
        'Remote scan plan omitted the data sequence number needed for ' +
          'row lineage in ' +
          `${this.read.task.file.path}`,
      );
    }
  }

  /**
   * Fills lineage, runs the filter callback, and projects an accepted row to
   * the output fields.
   * Returns undefined when the filter callback rejects the row.
   */
  finishRow(
    row: Row,
    visible: Row,
  ): Row | undefined {
    const { readLineage, alreadyProjected, predicate } = this.read;
    const { restrictions, options, signal, outputProjection, metadataColumns } =
      this.scan;
    const { outputLineage } = this;
    if (readLineage) {
      inheritRowLineage(
        row,
        readLineage,
        this.firstRowId,
        this.rowPosition,
        this.dataSequence,
        this.read.task.snapshotTimestamp,
      );
      if (metadataColumns?.lineageFields.length) {
        for (const field of metadataColumns.lineageFields) {
          const source = readLineage.find((item) => item.id === field.id);
          if (source) {
            visible[field.name] = row[source.name];
          }
        }
        if (predicate && predicate.evaluate(visible) !== true) {
          return;
        }
      }
    }
    if (restrictions && options.filter && readLineage && outputLineage) {
      copyLineage(visible, row, readLineage, outputLineage);
    }
    if (options.filter) {
      const keep = options.filter(visible);
      signal?.throwIfAborted();
      if (!keep) {
        return;
      }
    }
    const result = alreadyProjected
      ? visible
      : projectRow(visible, outputProjection);
    if (readLineage && outputLineage) {
      copyLineage(result, row, readLineage, outputLineage);
    }
    return result;
  }

  checkRowCount(): void {
    const { position, task } = this.read;
    if (position.row + BigInt(this.decodedRows) !== task.file.recordCount) {
      throw new IcebergError(
        'CORRUPT_DATA',
        `Unexpected row count in ${task.file.path}`,
      );
    }
  }
}

function deletedRowCount(
  exclusions: ColumnExclusions | undefined,
  length: number,
  signal: AbortSignal | undefined,
): number {
  if (!exclusions) {
    return 0;
  }
  let deleted = 0;
  for (let offset = 0; offset < length; offset += 4096) {
    signal?.throwIfAborted();
    deleted +=
      exclusions(offset, Math.min(4096, length - offset))
        ?.count ?? 0;
  }
  return deleted;
}

function selectBatchRows<Task>(
  batch: RowBatch,
  rowCount: number,
  settings: {
    task: Task;
    map:
      | ((
          row: Row,
          task: Task,
          position: bigint,
        ) => Row | undefined)
      | undefined;
    rewriteColumns: boolean;
    positioned: boolean;
    exclusions: ColumnExclusions | undefined;
    selectRow:
      | ((row: Row) => Row | undefined)
      | undefined;
    readLineage: LineageFields | undefined;
    outputLineage: LineageFields | undefined;
    firstRowId: bigint | null | undefined;
    firstPosition: bigint;
    dataSequence: bigint | undefined;
    snapshotTimestamp: bigint | null | undefined;
  },
): RowBatch {
  const {
    task,
    map,
    exclusions,
    selectRow,
    readLineage,
    outputLineage,
    firstRowId,
    firstPosition,
    dataSequence,
    snapshotTimestamp,
  } = settings;
  const select: RowBatchSelector | undefined =
    map || readLineage
      ? (row, offset) => {
          const visible = selectRow ? selectRow(row) : row;
          if (visible === undefined) {
            return;
          }
          const position =
            settings.positioned || readLineage
              ? firstPosition + BigInt(offset)
              : 0n;
          if (readLineage && outputLineage) {
            inheritRowLineage(
              row,
              readLineage,
              firstRowId,
              position,
              dataSequence,
              snapshotTimestamp,
            );
            if (visible !== row) {
              copyLineage(visible, row, readLineage, outputLineage);
            }
          }
          return map ? map(visible, task, position) : visible;
        }
      : selectRow;
  const visible =
    exclusions || select
      ? visibleRows(batch, rowCount, exclusions, select)
      : batch;
  const readColumns = batch.readColumns;
  if (
    settings.rewriteColumns &&
    readLineage &&
    readLineage.length === 2 &&
    firstRowId != null &&
    dataSequence !== undefined &&
    !map &&
    !exclusions &&
    !selectRow &&
    readColumns
  ) {
    // Rewrites can copy whole columns, filling lineage that the file leaves
    // null.
    visible.readRewriteColumns = () =>
      lineageRewriteColumns(
        readColumns.call(batch),
        readLineage,
        firstRowId,
        firstPosition,
        dataSequence,
      );
  }
  return visible;
}

/**
 * Fills lineage that a file leaves null from the file's first row ID and the
 * data sequence number.
 */
function inheritRowLineage(
  row: Row,
  [id, sequence, timestamp]: LineageFields,
  firstRowId: bigint | null | undefined,
  position: bigint,
  dataSequence: bigint | undefined,
  snapshotTimestamp: bigint | null | undefined,
): void {
  row[id.name] ??=
    firstRowId == null
      ? null
      : asLong(firstRowId + position, 'inherited row ID');
  row[sequence.name] ??= firstRowId == null ? null : dataSequence;
  if (timestamp) {
    row[timestamp.name] ??= snapshotTimestamp ?? null;
  }
}

function copyLineage(
  target: Row,
  row: Row,
  readLineage: LineageFields,
  outputLineage: LineageFields,
): void {
  for (const [index, field] of outputLineage.entries()) {
    const source = readLineage[index];
    if (source) {
      target[field.name] = row[source.name];
    }
  }
}

function lineageRewriteColumns(
  source: RowBatchColumns,
  fields: LineageFields,
  firstRowId: bigint,
  firstPosition: bigint,
  dataSequence: bigint,
): RewriteColumns | undefined {
  const id = source.names.length - 2;
  const sequence = source.names.length - 1;
  if (
    source.names[id] !== fields[0].name ||
    source.names[sequence] !== fields[1].name
  ) {
    return;
  }
  let rowId = firstRowId + firstPosition;
  return {
    names: source.names,
    rowCount: source.rowCount,
    appendTo(targets, count) {
      const ids = requiredValue(targets[id], "appendTo targets element");
      const sequences = requiredValue(
        targets[sequence],
        "appendTo targets element",
      );
      const start = ids.length;
      source.appendTo(targets, count);
      for (let row = start; row < start + count; row++, rowId++) {
        ids[row] ??= asLong(rowId, 'inherited row ID');
        sequences[row] ??= dataSequence;
      }
    },
  };
}
