import {
  configureNativeTaskRead,
  requiredReadFields,
  scanFieldPath,
  taskColumnSelection,
  taskLineageFields,
  taskReadProjection,
  trackTaskPositions,
} from './task-projection.js';
import type { ScanSourceTask, FileScanRange } from './planning.js';
import type { Field, PartitionSpec, Snapshot } from '../metadata/index.js';
import type { ReadProjection } from '../io/read-projection.js';
import {
  createReadAheadBufferBudget, readAheadBufferBudget, readAheadDemand,
} from '../io/read-ahead-budget.js';
import type { ReadAheadDemand } from '../io/read-ahead-budget.js';
import type { OrcReadOptions } from '../orc/read/encryption.js';
import {
  indexSchema,
  lineageFields,
  partitionSpecsById,
} from '../metadata/index.js';
import type { splitParquetReaders } from '../parquet/read/splits.js';
import {
  isDirectColumnPredicate,
  manifestPredicatesMatch,
  matchesIdentityPartition,
  identityPartitionValues,
} from './file-match.js';
import { includePath } from '../metadata/fields.js';
import {
  defaultNameMappingProperty,
  parseNameMapping,
} from '../metadata/name-mapping.js';
import { readLimit } from '../io/read-limits.js';
import { defaultPuffinBytes } from '../puffin/format.js';
import { changedSourceTypes } from './planning/scan-schema.js';
import type { BoundPredicate } from '../predicate/index.js';
import type { PartitionFilter } from '../predicate/types.js';
import { FileContent } from '../manifests/wire.js';
import { IcebergError } from '../errors.js';
import type { ScanContext, PreparedTask, TaskDeleteFiles }
  from './task-types.js';
import type { ScanOutput } from './output.js';
import type { EqualityFieldResolver } from './equality-fields.js';
import type { equalityFieldIds, TaskDeleteLoader }
  from './task-delete-loader.js';
import { checkedScanRange, openTaskBatches } from './task-batches.js';
import { bytesPerMebibyte } from '../units/bytes.js';

interface MetadataMatch {
  rows: 'all' | 'none' | 'unknown';
  identity?: Map<number, unknown>;
}

interface TaskDeleteReaders<Task extends ScanSourceTask> {
  loader: TaskDeleteLoader<Task>;
  equalityFields(): Promise<EqualityFieldResolver<Task>>;
  equalityIds: typeof equalityFieldIds;
}

const defaultEqualityDeleteKeyBytes = 64 * bytesPerMebibyte;
const noEqualityIds: ReadonlySet<number> = new Set();
const noDeletes: TaskDeleteFiles = {
  positionDeletes: [],
  streamedPositionDeletes: [],
  equalityDeletes: [],
};
let bindResidual: typeof import('../predicate/index.js').bindScanPredicate
  | undefined;
let deleteMasks: typeof import('./delete-files/masks.js') | undefined;
let countStreamedDeletes: typeof import('./delete-files/position-stream.js')
  .countWithPositionDeleteStreams | undefined;

export class TaskReadPlanner<T, Task extends ScanSourceTask> {
  /**
   * Output lineage field names, chosen to avoid the scan schema's own field
   * names.
   */
  readonly outputLineage: [Field, Field] | undefined;
  /**
   * Fields every task reads: the projection with predicate and restriction
   * inputs, or all fields for a filter callback.
   */
  private readonly readFields: Field[];
  private readonly readOptions: ReadProjection = {};
  private workersRequested = false;
  private readonly specs: Map<number, PartitionSpec>;
  /** ORC options for reads that mask columns the caller cannot decrypt. */
  private readonly maskedOrc: OrcReadOptions | undefined;
  /**
   * Manifest metrics may replace the user predicate for files where every row
   * matches.
   */
  private readonly canSkipPredicate: boolean;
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
    const {
      metadata,
      options,
      output,
      schema,
      restrictions,
      metadataColumns,
    } = scan;
    this.canSkipPredicate =
      manifestTasks &&
      !output.countFile &&
      !restrictions &&
      !options.filter &&
      !metadataColumns?.hasPredicate &&
      !!options.where &&
      isDirectColumnPredicate(options.where);
    const readFields = requiredReadFields(scan);
    this.readFields = readFields;
    if (options.readLimits) {
      this.readOptions.readLimits = options.readLimits;
      const budget = createReadAheadBufferBudget(
        options.readLimits.readAheadBufferBytes,
      );
      if (budget) {
        this.readOptions[readAheadBufferBudget] = budget;
      }
    }
    if (output.nativeColumns) {
      this.readOptions.requestParquetWorker = () => {
        this.workersRequested = true;
      };
    }
    // Rejects read schemas with conflicting field IDs before any data is read.
    indexSchema({
      type: 'struct',
      'schema-id': schema['schema-id'],
      fields: readFields,
    });
    this.outputLineage = options.lineage
      ? lineageFields(schema.fields)
      : undefined;
    if (metadata['format-version'] >= 4) {
      this.readOptions.tableLocation = metadata.location;
      if (output.retainFileUris) {
        this.readOptions.retainFileUris = true;
      }
    }
    const nameMapping = metadata.properties?.[defaultNameMappingProperty];
    if (nameMapping !== undefined) {
      this.readOptions.nameMapping = parseNameMapping(nameMapping);
    }
    if (options.orc) {
      this.readOptions.orc = { ...options.orc, missingKey: 'error' };
    }
    this.specs = partitionSpecsById(metadata);
    this.maskedOrc =
      options.orc?.missingKey === 'masked' && !options.filter && !restrictions
        ? options.orc
        : undefined;
    const puffinBytes = readLimit(
      options.readLimits?.puffinBlobBytes, defaultPuffinBytes,
      'puffinBlobBytes',
    );
    const equalityKeyBytes = readLimit(
      options.readLimits?.equalityDeleteKeyBytes,
      defaultEqualityDeleteKeyBytes, 'equalityDeleteKeyBytes',
    );
    let readers: Promise<TaskDeleteReaders<Task>> | undefined;
    let equalityFields: Promise<EqualityFieldResolver<Task>> | undefined;
    this.deleteReaders = () => (readers ??= import('./task-delete-loader.js')
      .then((deletes) => ({
        loader: new deletes.TaskDeleteLoader(
          scan, tasks, this.readOptions, puffinBytes, equalityKeyBytes,
        ),
        equalityFields: () => (equalityFields ??= import('./equality-fields.js')
          .then(({ EqualityFieldResolver }) => new EqualityFieldResolver(
            scan, this.readOptions, (task: Task) => this.identityValues(task),
            equalitySnapshots,
          ))),
        equalityIds: deletes.equalityFieldIds,
      })));
  }

  enableWorkers(): Promise<void> | undefined {
    if (this.workersRequested) {
      return import('../parquet/read/worker-pool.js').then(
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
    const { options, output, schema, metadataColumns } = this.scan;
    const { file } = task;
    const range = checkedScanRange(task);
    if (file.recordCount === 0n) {
      return { task, countedRows: 0n };
    }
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
    const readers = task.deletes.length
      ? await this.deleteReaders()
      : undefined;
    const equalityIds = readers?.equalityIds(task) ?? noEqualityIds;
    if (readers && equalityIds.size) {
      const equality = await readers.equalityFields();
      const withEquality = equality.includeFields(task, fields, equalityIds);
      fields = withEquality instanceof Promise
        ? await withEquality
        : withEquality;
    }
    const lineage = taskLineageFields(
      this.scan, file, fields, this.outputLineage,
    );
    const { readLineage, alreadyProjected } = lineage;
    fields = lineage.fields;
    const deletes = readers
      ? await readers.loader.loadDeletes(
          task, fields, range, demand, match.rows === 'unknown',
        )
      : noDeletes;
    const { equalityDeletes } = deletes;
    if (match.rows === 'all' && !equalityIds.size) {
      const counted = countTaskRows(file, deletes);
      const countedRows = counted instanceof Promise ? await counted : counted;
      return { task, countedRows };
    }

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
        identity: match.identity ?? identity ?? this.identityValues(task),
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

  private positionMasks(
    { positionDeletes: indexed, streamedPositionDeletes: streamed }:
    TaskDeleteFiles,
    range: FileScanRange | undefined,
    columnOutput: ScanOutput<T, Task>['columns'],
  ) {
    const { output } = this.scan;
    const hasPositionDeletes = indexed.length > 0 || streamed.length > 0;
    if (!indexed.length ||
        !(columnOutput || output.rowBatches?.enabled || output.countFile)) {
      return { hasPositionDeletes, deleteMask: undefined };
    }
    const indexes = range
      ? (this.splitPositionIndexes ??= new Map<Set<bigint>,
          BigInt64Array | null>())
      : undefined;
    const bind = (masks: typeof import('./delete-files/masks.js')) => ({
      hasPositionDeletes,
      deleteMask: masks.positionDeleteMask(indexed, indexes),
    });
    return deleteMasks ? bind(deleteMasks)
      : import('./delete-files/masks.js').then((masks) =>
          bind(deleteMasks = masks),
        );
  }

  private taskResidual(
    task: Task,
  ): BoundPredicate | Promise<BoundPredicate> | undefined {
    const { schema, options, restResiduals } = this.scan;
    const residual = task.residual;
    if (residual && (restResiduals || residual !== options.where)) {
      const bind = (binder: NonNullable<typeof bindResidual>) => binder(
        schema, residual, restResiduals, options.caseSensitive,
        options.functions,
      );
      if (bindResidual) {
        return bind(bindResidual);
      }
      return import('../predicate/index.js').then(({ bindScanPredicate }) =>
        bind(bindResidual = bindScanPredicate),
      );
    }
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

function countTaskRows(
  file: ScanSourceTask['file'],
  { positionDeletes, streamedPositionDeletes }: TaskDeleteFiles,
): bigint | Promise<bigint> {
  if (streamedPositionDeletes.length) {
    if (countStreamedDeletes) {
      return countStreamedDeletes(
        file, positionDeletes, streamedPositionDeletes,
      );
    }
    return import('./delete-files/position-stream.js').then((streams) =>
      (countStreamedDeletes = streams.countWithPositionDeleteStreams)(
        file, positionDeletes, streamedPositionDeletes,
      ),
    );
  }
  if (deleteMasks) {
    return deleteMasks.countRemainingRows(file, positionDeletes);
  }
  return import('./delete-files/masks.js').then((masks) =>
    (deleteMasks = masks).countRemainingRows(file, positionDeletes),
  );
}
