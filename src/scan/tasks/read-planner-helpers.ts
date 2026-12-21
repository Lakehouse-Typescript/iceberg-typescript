import type { LineageFields } from '../../metadata/schema/schema.js';
import type { ScanSourceTask, FileScanRange } from '../planning/index.js';
import type { Field, Snapshot } from '../../metadata/index.js';
import type { ReadProjection } from '../../io/read/projection.js';
import {
  createReadAheadBufferBudget,
  readAheadBufferBudget,
  readAheadDemand,
} from '../../io/read/ahead-budget.js';
import type { ReadAheadDemand } from '../../io/read/ahead-budget.js';
import type { OrcReadOptions } from '../../orc/read/encryption.js';
import { isDirectColumnPredicate } from '../planning/file-match.js';
import {
  defaultNameMappingProperty,
  parseNameMapping,
} from '../../metadata/name-mapping.js';
import { readLimit } from '../../io/read/limits.js';
import { defaultPuffinBytes } from '../../puffin/format.js';
import type {
  PreparedTask,
  ScanContext,
  TaskDeleteFiles,
} from './types.js';
import type { ScanOutput } from '../output/index.js';
import type { EqualityFieldResolver } from '../equality-fields.js';
import type { equalityFieldIds, TaskDeleteLoader }
  from './delete-loader.js';
import { bytesPerMebibyte } from '../../units/bytes.js';
import {
  configureNativeTaskRead,
  taskReadProjection,
} from './projection.js';
import type { splitParquetReaders } from '../../parquet/read/file/splits.js';
import { openTaskBatches } from './batches.js';

export interface PreparedReadTask<Task extends ScanSourceTask> {
  task: Task;
  range: FileScanRange | undefined;
  fields: Field[];
  readLineage: LineageFields | undefined;
  alreadyProjected: boolean;
  deletes: TaskDeleteFiles;
  predicate: import('../../predicate/index.js').BoundPredicate | undefined;
  residual: import('../../predicate/index.js').BoundPredicate | undefined;
  identity: Map<number, unknown>;
}

interface SimpleNativeReadInput<T, Task extends ScanSourceTask> {
  scan: ScanContext<T, Task>;
  task: Task;
  fields: Field[];
  readOptions: ReadProjection;
  maskedOrc: OrcReadOptions | undefined;
  demand: ReadAheadDemand | undefined;
  splitReaders: ReturnType<typeof splitParquetReaders>;
  identityValues(task: Task): Map<number, unknown>;
}

export interface TaskDeleteReaders<Task extends ScanSourceTask> {
  loader: TaskDeleteLoader<Task>;
  equalityFields(): Promise<EqualityFieldResolver<Task>>;
  equalityIds: typeof equalityFieldIds;
}

export const noEqualityIds: ReadonlySet<number> = new Set();
export const noDeletes: TaskDeleteFiles = {
  positionDeletes: [],
  streamedPositionDeletes: [],
  equalityDeletes: [],
};

const defaultEqualityDeleteKeyBytes = 64 * bytesPerMebibyte;
let deleteMasks: typeof import('../delete-files/masks.js') | undefined;
let countStreamedDeletes: typeof import('../delete-files/position-stream.js')
  .countWithPositionDeleteStreams | undefined;

export function canSkipTaskPredicate<T, Task extends ScanSourceTask>(
  scan: ScanContext<T, Task>,
  manifestTasks: boolean,
): boolean {
  const { output, restrictions, options, metadataColumns } = scan;
  return manifestTasks &&
    !output.countFile &&
    !restrictions &&
    !options.filter &&
    !metadataColumns?.hasPredicate &&
    !!options.where &&
    isDirectColumnPredicate(options.where);
}

export function supportsSimpleNativeColumns<T, Task extends ScanSourceTask>(
  scan: ScanContext<T, Task>,
): boolean {
  const { output, options, restrictions, restResiduals } = scan;
  return output.nativeColumns === true &&
    output.columns !== undefined &&
    !output.rowBatches?.enabled &&
    !output.countFile &&
    !output.finishTask &&
    !output.positioned &&
    !output.retainFileUris &&
    !output.remainingRows &&
    !options.where &&
    !options.filter &&
    !options.lineage &&
    options.limit === undefined &&
    !options.readLimits &&
    !restrictions &&
    !scan.metadataColumns &&
    !restResiduals;
}

export function createReadOptions<T, Task extends ScanSourceTask>(
  scan: ScanContext<T, Task>,
  requestWorker: () => void,
): ReadProjection {
  const { metadata, options, output } = scan;
  const readOptions: ReadProjection = {};
  if (options.readLimits) {
    readOptions.readLimits = options.readLimits;
    const budget = createReadAheadBufferBudget(
      options.readLimits.readAheadBufferBytes,
    );
    if (budget) {
      readOptions[readAheadBufferBudget] = budget;
    }
  }
  if (output.nativeColumns) {
    readOptions.requestParquetWorker = requestWorker;
  }
  if (metadata['format-version'] >= 4) {
    readOptions.tableLocation = metadata.location;
    if (output.retainFileUris) {
      readOptions.retainFileUris = true;
    }
  }
  const nameMapping = metadata.properties?.[defaultNameMappingProperty];
  if (nameMapping !== undefined) {
    readOptions.nameMapping = parseNameMapping(nameMapping);
  }
  if (options.orc) {
    readOptions.orc = { ...options.orc, missingKey: 'error' };
  }
  return readOptions;
}

export function maskedOrcOptions<T, Task extends ScanSourceTask>(
  scan: ScanContext<T, Task>,
): OrcReadOptions | undefined {
  const { options, restrictions } = scan;
  return options.orc?.missingKey === 'masked' &&
    !options.filter && !restrictions
    ? options.orc
    : undefined;
}

export function createDeleteReaderFactory<T, Task extends ScanSourceTask>(
  scan: ScanContext<T, Task>,
  tasks: readonly Task[],
  readOptions: ReadProjection,
  equalitySnapshots: readonly Snapshot[] | undefined,
  identityValues: (task: Task) => Map<number, unknown>,
): () => Promise<TaskDeleteReaders<Task>> {
  const puffinBytes = readLimit(
    scan.options.readLimits?.puffinBlobBytes,
    defaultPuffinBytes,
    'puffinBlobBytes',
  );
  const equalityKeyBytes = readLimit(
    scan.options.readLimits?.equalityDeleteKeyBytes,
    defaultEqualityDeleteKeyBytes,
    'equalityDeleteKeyBytes',
  );
  let readers: Promise<TaskDeleteReaders<Task>> | undefined;
  let equalityFields: Promise<EqualityFieldResolver<Task>> | undefined;
  return () => (readers ??= import('./delete-loader.js').then((deletes) => ({
    loader: new deletes.TaskDeleteLoader(
      scan, tasks, readOptions, puffinBytes, equalityKeyBytes,
    ),
    equalityFields: () => (equalityFields ??= import(
      '../equality-fields.js'
    ).then(({ EqualityFieldResolver }) => new EqualityFieldResolver(
      scan, readOptions, identityValues, equalitySnapshots,
    ))),
    equalityIds: deletes.equalityFieldIds,
  })));
}

export function countTaskRows(
  file: ScanSourceTask['file'],
  { positionDeletes, streamedPositionDeletes }: TaskDeleteFiles,
): bigint | Promise<bigint> {
  if (streamedPositionDeletes.length) {
    if (countStreamedDeletes) {
      return countStreamedDeletes(
        file, positionDeletes, streamedPositionDeletes,
      );
    }
    return import('../delete-files/position-stream.js').then((streams) =>
      (countStreamedDeletes = streams.countWithPositionDeleteStreams)(
        file, positionDeletes, streamedPositionDeletes,
      ),
    );
  }
  if (deleteMasks) {
    return deleteMasks.countRemainingRows(file, positionDeletes);
  }
  return import('../delete-files/masks.js').then((masks) =>
    (deleteMasks = masks).countRemainingRows(file, positionDeletes),
  );
}

export function positionMasks<T, Task extends ScanSourceTask>(
  deletes: TaskDeleteFiles,
  columnOutput: ScanOutput<T, Task>['columns'],
  output: ScanOutput<T, Task>,
  range: FileScanRange | undefined,
  getIndexes: (() => Map<Set<bigint>, BigInt64Array | null>) | undefined,
) {
  const { positionDeletes: indexed, streamedPositionDeletes: streamed } =
    deletes;
  const hasPositionDeletes = indexed.length > 0 || streamed.length > 0;
  if (!indexed.length ||
      !(columnOutput || output.rowBatches?.enabled || output.countFile)) {
    return { hasPositionDeletes, deleteMask: undefined };
  }
  const indexes = range ? getIndexes?.() : undefined;
  const bind = (masks: typeof import('../delete-files/masks.js')) => ({
    hasPositionDeletes,
    deleteMask: masks.positionDeleteMask(indexed, indexes),
  });
  return deleteMasks ? bind(deleteMasks)
    : import('../delete-files/masks.js').then((masks) =>
        bind(deleteMasks = masks),
      );
}

export function prepareSimpleNativeColumns<T, Task extends ScanSourceTask>({
  scan,
  task,
  fields,
  readOptions,
  maskedOrc,
  demand,
  splitReaders,
  identityValues,
}: SimpleNativeReadInput<T, Task>): PreparedTask<T, Task> {
  const { file } = task;
  const position = { row: 0n };
  const dataRead = taskReadProjection(
    scan,
    file,
    fields,
    readOptions,
    maskedOrc,
    {
      position,
      range: undefined,
      identity: identityValues(task),
      predicate: undefined,
      residual: undefined,
      equalityIds: noEqualityIds,
      equalityDeletes: [],
      readLineage: undefined,
    },
  );
  if (demand) {
    dataRead[readAheadDemand] = demand;
  }
  configureNativeTaskRead(
    dataRead, file.format, fields, undefined, false, undefined, false,
  );
  return {
    task,
    batches: openTaskBatches(
      scan, splitReaders, task, fields, dataRead, undefined,
    ),
    position,
    trackPositions: false,
    readLineage: undefined,
    deletes: { ...noDeletes, deleteMask: undefined },
    predicate: undefined,
    residual: undefined,
    alreadyProjected: true,
    columnOutput: scan.output.columns,
    selection: undefined,
  };
}
