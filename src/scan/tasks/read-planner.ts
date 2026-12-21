import type { LineageFields } from '../../metadata/schema/schema.js';
import {
  configureNativeTaskRead,
  requiredReadFields,
  scanFieldPath,
  taskColumnSelection,
  taskLineageFields,
  taskReadProjection,
  trackTaskPositions,
} from './projection.js';
import type { ScanSourceTask, FileScanRange } from '../planning/index.js';
import type { Field, PartitionSpec, Snapshot } from '../../metadata/index.js';
import type { ReadProjection } from '../../io/read/projection.js';
import { readAheadDemand } from '../../io/read/ahead-budget.js';
import type { ReadAheadDemand } from '../../io/read/ahead-budget.js';
import type { OrcReadOptions } from '../../orc/read/encryption.js';
import {
  indexSchema,
  lineageFields,
  partitionSpecsById,
} from '../../metadata/index.js';
import type { splitParquetReaders } from '../../parquet/read/file/splits.js';
import {
  manifestPredicatesMatch,
  matchesIdentityPartition,
  identityPartitionValues,
} from '../planning/file-match.js';
import { includePath } from '../../metadata/schema/fields.js';
import { changedSourceTypes } from '../planning/scan-schema.js';
import type { BoundPredicate } from '../../predicate/index.js';
import type { positionDeleteMask } from '../deletes.js';
import type { PartitionFilter } from '../../predicate/expression/types.js';
import { FileContent } from '../../manifests/wire.js';
import { IcebergError } from '../../errors.js';
import { bindTaskResidual } from './residual.js';
import type { ScanContext, PreparedTask, TaskDeleteFiles }
  from './types.js';
import { checkedScanRange, openTaskBatches } from './batches.js';
import {
  canSkipTaskPredicate,
  countTaskRows,
  createDeleteReaderFactory,
  createReadOptions,
  maskedOrcOptions,
  noDeletes,
  noEqualityIds,
  prepareSimpleNativeColumns,
  positionMasks,
  supportsSimpleNativeColumns,
} from './read-planner-helpers.js';
import type {
  PreparedReadTask,
  TaskDeleteReaders,
} from './read-planner-helpers.js';

interface MetadataMatch {
  rows: 'all' | 'none' | 'unknown';
  identity?: Map<number, unknown>;
}

interface PositionMaskResult {
  hasPositionDeletes: boolean;
  deleteMask: ReturnType<typeof positionDeleteMask> | undefined;
}

export class TaskReadPlanner<T, Task extends ScanSourceTask> {
  /**
   * Output lineage field names, chosen to avoid the scan schema's own field
   * names.
   */
  readonly outputLineage: LineageFields | undefined;
  /**
   * Fields every task reads: the projection with predicate and restriction
   * inputs, or all fields for a filter callback.
   */
  private readonly readFields: Field[];
  private readonly readOptions: ReadProjection;
  private workersRequested = false;
  private readonly specs: Map<number, PartitionSpec>;
  /** ORC options for reads that mask columns the caller cannot decrypt. */
  private readonly maskedOrc: OrcReadOptions | undefined;
  /**
   * Manifest metrics may replace the user predicate for files where every row
   * matches.
   */
  private readonly canSkipPredicate: boolean;
  private readonly simpleNativeColumns: boolean;
  private readonly deleteReaders: () => Promise<TaskDeleteReaders<Task>>;
  private splitPositionIndexes:
    Map<Set<bigint>, BigInt64Array | null> | undefined;
  private changedTypes: ReadonlySet<number> | undefined;
  private readonly nonmatchingPartitions = new Map<number, PartitionFilter>();
  private fieldsById: ReturnType<typeof indexSchema> | undefined;

  constructor(
    private readonly scan: ScanContext<T, Task>,
    tasks: readonly Task[],
    manifestTasks: boolean,
    private readonly splitReaders: ReturnType<typeof splitParquetReaders>,
    equalitySnapshots?: readonly Snapshot[],
  ) {
    this.canSkipPredicate = canSkipTaskPredicate(scan, manifestTasks);
    this.simpleNativeColumns = supportsSimpleNativeColumns(scan);
    const readFields = requiredReadFields(scan);
    this.readFields = readFields;
    this.readOptions = createReadOptions(scan, () => {
      this.workersRequested = true;
    });
    // Rejects read schemas with conflicting field IDs before any data is read.
    indexSchema({
      type: 'struct',
      'schema-id': scan.schema['schema-id'],
      fields: readFields,
    });
    this.outputLineage = scan.options.lineage
      ? lineageFields(scan.schema.fields, scan.metadata['format-version'])
      : undefined;
    this.specs = partitionSpecsById(scan.metadata);
    this.maskedOrc = maskedOrcOptions(scan);
    this.deleteReaders = createDeleteReaderFactory(
      scan,
      tasks,
      this.readOptions,
      equalitySnapshots,
      (task) => this.identityValues(task),
    );
  }

  enableWorkers(): Promise<void> | undefined {
    if (this.workersRequested) {
      return import('../../parquet/read/worker-pool.js').then(
        ({ enableParquetWorkers }) => enableParquetWorkers(),
      );
    }
  }

  private predicateForTask(
    task: Task,
    residual: BoundPredicate | undefined,
  ) {
    const { schema, projection } = this.scan;
    const { file } = task;
    let predicate = this.scan.predicate;
    let fields = this.readFields;
    let identity: Map<number, unknown> | undefined;
    if (
      this.canSkipPredicate &&
      predicate &&
      !residual &&
      (
        (file.format === 'PARQUET' && file.valueCounts?.size &&
          manifestPredicatesMatch(
            file,
            predicate,
            undefined,
            (this.fieldsById ??= indexSchema(schema)),
          )) || this.partitionMatches(task, predicate)
      )
    ) {
      // Every row matches, so read only the output fields and skip the
      // predicate.
      predicate = undefined;
      fields = projection;
    }
    if (
      this.canSkipPredicate &&
      !residual &&
      file.format === 'PARQUET' &&
      predicate?.conjuncts
    ) {
      const partition = this.identityValues(task);
      identity = partition;
      if (partition.size) {
        const changed = (this.changedTypes ??= changedSourceTypes(
          this.scan.metadata,
          schema,
        ));
        const remaining = predicate.conjuncts.filter(
          (child) =>
            matchesIdentityPartition(child, schema, partition, changed) !==
            true,
        );
        const candidate = remaining.length === 1 ? remaining[0] : undefined;
        if (candidate?.integerRange) {
          // Identity partition values prove the other clauses for every row in
          // this file.
          predicate = candidate;
          fields = projection;
          for (const id of candidate.fieldIds) {
            fields = includePath(fields, scanFieldPath(schema.fields, id));
          }
        }
      }
    }
    return { predicate, fields, identity };
  }

  private partitionMatches(task: Task, predicate: BoundPredicate): boolean {
    const spec = this.specs.get(task.specId);
    if (!spec?.fields.length) {
      return false;
    }
    let mightNotMatch = this.nonmatchingPartitions.get(task.specId);
    if (!mightNotMatch) {
      const { metadata, schema } = this.scan;
      this.changedTypes ??= changedSourceTypes(metadata, schema);
      mightNotMatch = predicate.project(spec, this.changedTypes, true);
      this.nonmatchingPartitions.set(task.specId, mightNotMatch);
    }
    return !mightNotMatch(task.file.partition);
  }

  async prepare(
    task: Task, demand?: ReadAheadDemand,
  ): Promise<PreparedTask<T, Task>> {
    const { file } = task;
    const range = checkedScanRange(task);
    if (file.recordCount === 0n) {
      return { task, countedRows: 0n };
    }
    if (this.canPrepareSimpleNative(task, range)) {
      return this.prepareSimpleNativeColumns(task, demand);
    }
    return this.prepareTask(task, range, demand);
  }

  private canPrepareSimpleNative(
    task: Task,
    range: FileScanRange | undefined,
  ): boolean {
    const { file } = task;
    return this.simpleNativeColumns &&
      file.format === 'PARQUET' &&
      !range && !task.residual && !task.deletes.length &&
      file.keyMetadata == null && !file.columnFiles?.length &&
      !file.deletionVector;
  }

  private async prepareTask(
    task: Task,
    range: FileScanRange | undefined,
    demand: ReadAheadDemand | undefined,
  ): Promise<PreparedTask<T, Task>> {
    const { schema } = this.scan;
    const { file } = task;
    const binding = this.taskResidual(task);
    const residual = binding instanceof Promise ? await binding : binding;
    const taskPredicate = this.predicateForTask(task, residual);
    const { predicate, identity } = taskPredicate;
    let { fields } = taskPredicate;
    const match = this.matchFromMetadata(task, predicate, residual, range);
    if (match.rows === 'none') {
      return { task, countedRows: 0n };
    }
    for (const id of residual?.fieldIds ?? []) {
      fields = includePath(fields, scanFieldPath(schema.fields, id));
    }
    const { readers, equalityIds } = await this.prepareDeleteFields(task);
    fields = await this.includeEqualityFields(
      task, fields, readers, equalityIds,
    );
    const lineage = taskLineageFields(
      this.scan, task, fields, this.outputLineage,
    );
    const { readLineage, alreadyProjected } = lineage;
    fields = lineage.fields;
    const deletes = readers
      ? await readers.loader.loadDeletes(
          task, fields, range, demand, match.rows === 'unknown',
        )
      : noDeletes;
    if (match.rows === 'all' && !equalityIds.size) {
      const counted = countTaskRows(file, deletes);
      const countedRows = counted instanceof Promise ? await counted : counted;
      return { task, countedRows };
    }
    return this.openPreparedTask({
      task,
      range,
      fields,
      readLineage,
      alreadyProjected,
      deletes,
      predicate,
      residual,
      identity: match.identity ?? identity ?? this.identityValues(task),
    }, demand, equalityIds);
  }

  private async prepareDeleteFields(
    task: Task,
  ): Promise<{
    readers: TaskDeleteReaders<Task> | undefined;
    equalityIds: ReadonlySet<number>;
  }> {
    const readers = task.deletes.length
      ? await this.deleteReaders()
      : undefined;
    return {
      readers,
      equalityIds: readers?.equalityIds(task) ?? noEqualityIds,
    };
  }

  private async includeEqualityFields(
    task: Task,
    fields: Field[],
    readers: TaskDeleteReaders<Task> | undefined,
    equalityIds: ReadonlySet<number>,
  ): Promise<Field[]> {
    if (!readers || !equalityIds.size) {
      return fields;
    }
    const equality = await readers.equalityFields();
    const withEquality = equality.includeFields(task, fields, equalityIds);
    return withEquality instanceof Promise ? await withEquality : withEquality;
  }

  private async openPreparedTask(
    plan: PreparedReadTask<Task>,
    demand: ReadAheadDemand | undefined,
    equalityIds: ReadonlySet<number>,
  ): Promise<PreparedTask<T, Task>> {
    const { task, range, fields, readLineage, alreadyProjected, deletes,
      predicate, residual, identity } = plan;
    const { output, options, metadataColumns } = this.scan;
    const { file } = task;
    const { equalityDeletes } = deletes;
    const position = { row: 0n };
    const dataRead = taskReadProjection(
      this.scan,
      file,
      fields,
      this.readOptions,
      this.maskedOrc,
      {
        position,
        range,
        identity,
        predicate: metadataColumns?.hasPredicate ? undefined : predicate,
        residual,
        equalityIds,
        equalityDeletes,
        readLineage,
      },
    );
    if (demand) {
      dataRead[readAheadDemand] = demand;
    }
    const { columnOutput, selection } = taskColumnSelection(
      this.scan,
      task,
      fields,
      readLineage,
      equalityDeletes,
      predicate,
      residual,
      position,
    );
    const masks = this.positionMasks(deletes, range, columnOutput);
    const { deleteMask, hasPositionDeletes } =
      masks instanceof Promise ? await masks : masks;
    if (output.nativeColumns && columnOutput) {
      configureNativeTaskRead(
        dataRead,
        file.format,
        fields,
        selection,
        hasPositionDeletes,
        range,
        options.limit !== undefined,
      );
    }
    return {
      task,
      batches: openTaskBatches(
        this.scan, this.splitReaders, task, fields, dataRead, range,
      ),
      position,
      trackPositions: trackTaskPositions(
        this.scan, file, readLineage,
        hasPositionDeletes,
      ),
      readLineage,
      deletes: { ...deletes, deleteMask },
      predicate,
      residual,
      alreadyProjected,
      columnOutput,
      selection,
    };
  }

  private prepareSimpleNativeColumns(
    task: Task,
    demand: ReadAheadDemand | undefined,
  ): PreparedTask<T, Task> {
    return prepareSimpleNativeColumns({
      scan: this.scan,
      task,
      fields: this.readFields,
      readOptions: this.readOptions,
      maskedOrc: this.maskedOrc,
      demand,
      splitReaders: this.splitReaders,
      identityValues: (input) => this.identityValues(input),
    });
  }

  private positionMasks(
    deletes: TaskDeleteFiles,
    range: FileScanRange | undefined,
    columnOutput: ScanContext<T, Task>['output']['columns'],
  ): PositionMaskResult | Promise<PositionMaskResult> {
    return positionMasks(
      deletes,
      columnOutput,
      this.scan.output,
      range,
      range
        ? () => this.splitPositionIndexes ??= new Map<
          Set<bigint>, BigInt64Array | null
        >()
        : undefined,
    );
  }

  private taskResidual(
    task: Task,
  ): BoundPredicate | Promise<BoundPredicate> | undefined {
    const { schema, options, restResiduals } = this.scan;
    return bindTaskResidual(task, schema, options, restResiduals);
  }

  /**
   * For counts, checks whether partition values or manifest metrics settle how
   * many rows match, so the
   * task can be counted without reading data.
   */
  private matchFromMetadata(
    task: Task,
    predicate: BoundPredicate | undefined,
    residual: BoundPredicate | undefined,
    range: FileScanRange | undefined,
  ): MetadataMatch {
    const { options, output, restrictions, metadata, schema, metadataColumns } =
      this.scan;
    const { file } = task;
    // Rewrites still open non-Parquet files and files that require a file key.
    const canCountWithoutData =
      !output.finishTask ||
      (file.format === 'PARQUET' && file.keyMetadata == null);
    if (
      !output.countFile ||
      !canCountWithoutData ||
      range ||
      restrictions ||
      options.filter ||
      metadataColumns
    ) {
      return { rows: 'unknown' };
    }
    if (!predicate && !residual) {
      return { rows: 'all' };
    }
    const identity = this.identityValues(task);
    this.changedTypes ??= changedSourceTypes(metadata, schema);
    const userMatch = matchesIdentityPartition(
      predicate,
      schema,
      identity,
      this.changedTypes,
    );
    const residualMatch = matchesIdentityPartition(
      residual,
      schema,
      identity,
      this.changedTypes,
    );
    if (userMatch === false || residualMatch === false) {
      return { rows: 'none', identity };
    }
    if (userMatch === true && residualMatch === true) {
      return { rows: 'all', identity };
    }
    // Equality deletes can remove matching rows that the metrics count.
    const metricsApply =
      file.format === 'PARQUET' &&
      file.valueCounts?.size &&
      !task.deletes.some(
        (deletion) => deletion.file.content === FileContent.EqualityDeletes,
      );
    const allMatch =
      metricsApply &&
      manifestPredicatesMatch(
        file,
        userMatch === undefined ? predicate : undefined,
        residualMatch === undefined ? residual : undefined,
        (this.fieldsById ??= indexSchema(schema)),
      );
    return { rows: allMatch ? 'all' : 'unknown', identity };
  }

  private identityValues(task: Task): Map<number, unknown> {
    const spec = this.specs.get(task.specId);
    if (!spec) {
      throw new IcebergError(
        'INVALID_METADATA',
        `Unknown partition spec ${task.specId} for ${task.file.path}`,
      );
    }
    return identityPartitionValues(spec, task.file.partition);
  }
}
