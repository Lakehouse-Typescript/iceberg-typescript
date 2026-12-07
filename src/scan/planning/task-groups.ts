import { IcebergError } from '../../errors.js';
import {
  cancellableReadIterator,
  withReadSignal,
} from '../../io/files/file-io.js';
import { asLong, selectSnapshot } from '../../metadata/index.js';
import type { LongLike, TableMetadata } from '../../metadata/index.js';
import type { FileIO } from '../../io/files/file-io.js';
import { iterateFileTaskBatches, planFiles } from './file-plans.js';
import { parquetSplitOffsets } from './splits.js';
import { bindScanTasks, scanTaskContext } from '../tasks/context.js';
import type {
  FileScanRange,
  FileScanTask,
  PlanOptions,
} from './index.js';
import { bytesPerMebibyteBigInt } from '../../units/bytes.js';

export interface PlanTasksOptions extends PlanOptions {
  targetSize?: LongLike;
  lookback?: number;
  openFileCost?: LongLike;
  signal?: AbortSignal | undefined;
}

function readSplitSetting(
  metadata: TableMetadata,
  key: string,
  override: LongLike | undefined,
  fallback: bigint,
): bigint {
  if (override !== undefined) {
    return asLong(override, key);
  }
  const raw = metadata.properties?.[key];
  if (raw === undefined) {
    return fallback;
  }
  if (!/^[+-]?\d+$/.test(raw)) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `Invalid signed 64-bit integer for ${key}`,
    );
  }
  return asLong(BigInt(raw), key);
}

interface TaskBin {
  weight: bigint;
  tasks: FileScanTask[];
  lastFileTask?: FileScanTask;
}

function removeLargestBin(bins: TaskBin[]): FileScanTask[] | undefined {
  let largestIndex = 0;
  let largestWeight = -1n;
  for (const [index, candidate] of bins.entries()) {
    if (candidate.weight <= largestWeight) {
      continue;
    }
    largestIndex = index;
    largestWeight = candidate.weight;
  }
  const [largest] = bins.splice(largestIndex, 1);
  return largest?.tasks;
}

export async function planTasks(
  io: FileIO,
  metadata: TableMetadata,
  options: PlanTasksOptions = {},
): Promise<FileScanTask[][]> {
  async function* fileTaskBatches() {
    // A complete plan can read data and delete manifests in the same batch.
    yield await planFiles(
      withReadSignal(io, options.signal),
      metadata,
      options,
    );
  }
  const groups: FileScanTask[][] = [];
  for await (const group of packTaskGroups(
    fileTaskBatches(),
    metadata,
    options,
    options.signal,
  )) {
    groups.push(group);
  }
  return groups;
}

export function iterateTaskGroups(
  io: FileIO,
  metadata: TableMetadata,
  options: PlanTasksOptions = {},
): AsyncGenerator<FileScanTask[], void, unknown> {
  return cancellableReadIterator(options.signal, async function* (signal) {
    const context = scanTaskContext(
      metadata,
      selectSnapshot(metadata, options),
      options,
    );
    for await (const group of packTaskGroups(
      iterateFileTaskBatches(withReadSignal(io, signal), metadata, options),
      metadata,
      options,
      signal,
    )) {
      yield bindScanTasks(group, context);
    }
  });
}

function taskGroupSettings(
  metadata: TableMetadata,
  options: PlanTasksOptions,
) {
  const targetSplitSize = readSplitSetting(
    metadata,
    'read.split.target-size',
    options.targetSize,
    128n * bytesPerMebibyteBigInt,
  );
  const lookback = Number(
    readSplitSetting(
      metadata,
      'read.split.planning-lookback',
      options.lookback,
      10n,
    ),
  );
  const openFileCost = readSplitSetting(
    metadata,
    'read.split.open-file-cost',
    options.openFileCost,
    4n * bytesPerMebibyteBigInt,
  );
  if (targetSplitSize <= 0n) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'Target split size must be positive',
    );
  }
  if (lookback < 1 || lookback > 0x7fffffff) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'Split planning lookback must be a positive 32-bit integer',
    );
  }
  if (openFileCost < 0n) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'File open cost must be nonnegative',
    );
  }
  return { targetSplitSize, lookback, openFileCost };
}

async function* packTaskGroups(
  batches: AsyncIterable<
    Iterable<FileScanTask, unknown, unknown>,
    unknown,
    unknown
  >,
  metadata: TableMetadata,
  options: PlanTasksOptions,
  signal?: AbortSignal,
): AsyncGenerator<FileScanTask[], void, unknown> {
  signal?.throwIfAborted();
  const { targetSplitSize, lookback, openFileCost } =
    taskGroupSettings(metadata, options);

  const bins: TaskBin[] = [];
  function addFileTask(
    fileTask: FileScanTask,
    deleteBytes: bigint,
    minimumWeight: bigint,
    range?: FileScanRange,
  ): FileScanTask[] | undefined {
    signal?.throwIfAborted();
    const dataAndDeleteBytes =
      (range?.length ?? fileTask.file.fileSize) + deleteBytes;
    const weight =
      dataAndDeleteBytes > minimumWeight
        ? dataAndDeleteBytes
        : minimumWeight;
    let bin = bins.find(
      (candidate) => candidate.weight + weight <= targetSplitSize,
    );
    if (!bin) {
      bin = { weight: 0n, tasks: [] };
      bins.push(bin);
    }
    bin.weight += weight;
    const previous = bin.tasks.at(-1);
    if (
      range &&
      bin.lastFileTask === fileTask &&
      previous?.range &&
      previous.range.start + previous.range.length === range.start
    ) {
      previous.range.length += range.length;
    } else {
      bin.tasks.push(range ? { ...fileTask, range } : fileTask);
    }
    bin.lastFileTask = fileTask;

    if (bins.length > lookback) {
      return removeLargestBin(bins);
    }
  }

  for await (const batch of batches) {
    for (const task of batch) {
      const deleteBytes = task.deletes.reduce(
        (sum, { file }) =>
          sum +
          (file.format === 'PUFFIN'
            ? (file.contentSize ?? file.fileSize)
            : file.fileSize),
        0n,
      );
      const minimumWeight = BigInt(1 + task.deletes.length) * openFileCost;
      const offsets = parquetSplitOffsets(task.file);
      if (!offsets) {
        const completedGroup = addFileTask(task, deleteBytes, minimumWeight);
        if (completedGroup) {
          yield completedGroup;
        }
        continue;
      }
      for (const [index, start] of offsets.entries()) {
        const end = offsets[index + 1] ?? task.file.fileSize;
        const range = { start, length: end - start };
        const completedGroup = addFileTask(
          task,
          deleteBytes,
          minimumWeight,
          range,
        );
        if (completedGroup) {
          yield completedGroup;
        }
      }
    }
  }
  for (const bin of bins) {
    signal?.throwIfAborted();
    yield bin.tasks;
  }
  signal?.throwIfAborted();
}
