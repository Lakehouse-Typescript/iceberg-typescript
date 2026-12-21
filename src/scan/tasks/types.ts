import type { LineageFields } from '../../metadata/schema/schema.js';
import type { Row } from '../../rows/index.js';
import type { Schema, Snapshot, Field, TableMetadata }
  from '../../metadata/index.js';
import type { FileIO } from '../../io/files/file-io.js';
import type { ScanMetadataColumns } from '../metadata/columns.js';
import type { ScanSourceTask } from '../planning/index.js';
import type { RowBatch } from '../../rows/batches.js';
import type {
  PositionDeletes,
  EqualityDelete,
  positionDeleteMask,
} from '../deletes.js';
import type { BoundPredicate } from '../../predicate/index.js';
import type { ScanOutput, ColumnSelection } from '../output/index.js';
import type { ScanOptions } from '../planning/options.js';
import type { PositionDeleteStream } from '../delete-files/position-stream.js';

/**
 * Catalog read restrictions: rows a caller may not see, and values it must see
 * masked.
 */
export interface ScanReadRestrictions {
  fieldIds: ReadonlySet<number>;
  accepts(row: Row): boolean;
  project(row: Row): Row;
}

export type ScanTaskPlan<Task> =
  readonly Task[] | AsyncIterable<Task, void, unknown>;

export interface ScanSource<Task> {
  schema: Schema;
  plan: (io: FileIO) => ScanTaskPlan<Task> | Promise<ScanTaskPlan<Task>>;
  snapshot?: Snapshot | Snapshot[] | undefined;
  /**
   * The scan may read historical manifest schemas using its table credentials.
   */
  equalitySnapshots?: readonly Snapshot[] | undefined;
  metadataColumns?: ScanMetadataColumns | undefined;
  /**
   * The tasks come from this library's manifest planning rather than from the
   * caller.
   */
  manifestTasks?: boolean;
  restResiduals?: boolean;
}

/**
 * A task answered from metadata. Its visible row count is known, and no data
 * needs reading.
 */
interface CountedTask<Task> {
  task: Task;
  countedRows: bigint;
  batches?: undefined;
}

interface TaskPositions {
  /** File position of the next row. Readers advance it past rows they prune. */
  position: { row: bigint };
  /**
   * Rows need file positions, for position deletes, lineage, positioned output,
   * or non-Parquet reads.
   */
  trackPositions: boolean;
  readLineage: LineageFields | undefined;
}

export interface TaskDeleteFiles {
  positionDeletes: PositionDeletes[];
  streamedPositionDeletes: PositionDeleteStream[];
  equalityDeletes: EqualityDelete[];
}

interface TaskDeleteState extends TaskDeleteFiles {
  deleteMask: ReturnType<typeof positionDeleteMask> | undefined;
}

interface TaskFilter<T, Task extends ScanSourceTask> {
  /**
   * The user predicate, unless manifest metrics show that every row matches it.
   */
  predicate: BoundPredicate | undefined;
  residual: BoundPredicate | undefined;
  alreadyProjected: boolean;
  columnOutput: ScanOutput<T, Task>['columns'];
  /**
   * Filters and reshapes column batch rows, when the task has predicates or
   * equality deletes.
   */
  selection: ColumnSelection | undefined;
}

export interface TaskRead<T, Task extends ScanSourceTask>
  extends TaskPositions, TaskFilter<T, Task> {
  task: Task;
  deletes: TaskDeleteState;
  countedRows?: undefined;
  batches: AsyncGenerator<RowBatch, void, unknown>;
}

export type PreparedTask<T, Task extends ScanSourceTask> =
  CountedTask<Task> | TaskRead<T, Task>;

interface ScanReadContext {
  /** The caller's file I/O. */
  fileIO: FileIO;
  /** File I/O bound to the scan signal. */
  scanIO: FileIO;
  /**
   * Aborts on caller cancellation or when the scan closes with reads in flight.
   */
  signal: AbortSignal | undefined;
}

interface ScanProjectionContext {
  metadata: TableMetadata;
  options: ScanOptions<object>;
  schema: Schema;
  restrictions: ScanReadRestrictions | undefined;
  predicate: BoundPredicate | undefined;
  restResiduals: boolean;
  projection: Field[];
  outputProjection: Field[];
  metadataColumns: ScanMetadataColumns | undefined;
  rowGroupConcurrency: number;
}

export interface ScanContext<T, Task extends ScanSourceTask>
  extends ScanReadContext, ScanProjectionContext {
  output: ScanOutput<T, Task>;
  remaining(): number;
}
