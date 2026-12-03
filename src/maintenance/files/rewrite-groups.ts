import { IcebergError } from '../../errors.js';
import { asLong } from '../../metadata/index.js';
import type { LongLike } from '../../metadata/index.js';
import type { PlannedFile } from '../../scan/planning/index.js';
import { bytesPerGibibyteBigInt } from '../../units/bytes.js';

export type RewriteJobOrder =
  'none' | 'bytes-asc' | 'bytes-desc' | 'files-asc' | 'files-desc';

export interface FileRewriteSelection {
  minFileSizeBytes?: LongLike;
  maxFileSizeBytes?: LongLike;
  minInputFiles?: number;
  maxFileGroupSizeBytes?: LongLike;
  maxFileGroupInputFiles?: number;
  maxFilesToRewrite?: number;
  rewriteJobOrder?: RewriteJobOrder;
  rewriteAll?: boolean;
}

export interface FileRewriteGroup<T> {
  tasks: T[];
  bytes: bigint;
  forced?: boolean;
}

export type PlannedFileRewriteGroup<T> =
  Omit<FileRewriteGroup<T>, 'tasks'> & { tasks: [T, ...T[]] };

function positiveInteger(value: number, option: string): number {
  if (!Number.isSafeInteger(value) || value <= 0) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `${option} must be a positive integer`,
    );
  }
  return value;
}

function rewriteComparator(order: RewriteJobOrder) {
  switch (order) {
    case 'none':
      return;
    case 'bytes-asc':
    case 'bytes-desc':
    case 'files-asc':
    case 'files-desc': {
      const byBytes = order.startsWith('bytes-');
      const ascending = order.endsWith('-asc');
      return (
        left: FileRewriteGroup<PlannedFile>,
        right: FileRewriteGroup<PlannedFile>,
      ): number => {
        const a = byBytes ? left.bytes : left.tasks.length;
        const b = byBytes ? right.bytes : right.tasks.length;
        if (a === b) {
          return 0;
        }
        return a < b === ascending ? -1 : 1;
      };
    }
    default:
      throw new IcebergError(
        'INVALID_ARGUMENT',
        'Invalid rewriteJobOrder: ' + order,
      );
  }
}

function limitRewriteGroups<T extends PlannedFile>(
  groups: PlannedFileRewriteGroup<T>[],
  remaining: number,
): PlannedFileRewriteGroup<T>[] {
  const selected: PlannedFileRewriteGroup<T>[] = [];
  for (const group of groups) {
    if (!remaining) {
      break;
    }
    if (group.tasks.length <= remaining) {
      selected.push(group);
      remaining -= group.tasks.length;
    } else {
      const [first, ...rest] = group.tasks;
      const tasks: [T, ...T[]] = [first, ...rest.slice(0, remaining - 1)];
      selected.push({
        tasks,
        bytes: tasks.reduce((sum, task) => sum + task.file.fileSize, 0n),
      });
      break;
    }
  }
  return selected;
}

export function fileRewritePlanner<T extends PlannedFile>(
  target: bigint,
  selection: FileRewriteSelection,
  partition: (task: T) => string,
  forceRewrite?: (task: T) => boolean,
) {
  const min =
    selection.minFileSizeBytes === undefined
      ? (target * 3n) / 4n
      : asLong(selection.minFileSizeBytes, 'minFileSizeBytes');
  const max =
    selection.maxFileSizeBytes === undefined
      ? (target * 18n) / 10n + (target === 1n ? 1n : 0n)
      : asLong(selection.maxFileSizeBytes, 'maxFileSizeBytes');
  if (min < 0n || min >= target || max <= target) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'Compaction requires 0 <= minFileSizeBytes < target < maxFileSizeBytes',
    );
  }
  const maxBytes =
    selection.maxFileGroupSizeBytes === undefined
      ? 100n * bytesPerGibibyteBigInt
      : asLong(selection.maxFileGroupSizeBytes, 'maxFileGroupSizeBytes');
  if (maxBytes <= 0n) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'maxFileGroupSizeBytes must be positive',
    );
  }
  const minFiles = positiveInteger(
    selection.minInputFiles ?? 5,
    'minInputFiles',
  );
  const maxFiles = positiveInteger(
    selection.maxFileGroupInputFiles ?? Number.MAX_SAFE_INTEGER,
    'maxFileGroupInputFiles',
  );
  const limit =
    selection.maxFilesToRewrite === undefined
      ? undefined
      : positiveInteger(selection.maxFilesToRewrite, 'maxFilesToRewrite');
  const compare = rewriteComparator(
    selection.rewriteJobOrder === undefined
      ? 'none'
      : selection.rewriteJobOrder,
  );
  const rewriteAll = selection.rewriteAll === true;

  return (
    files: Iterable<T, unknown, unknown>,
  ): PlannedFileRewriteGroup<T>[] => {
    const partitions = new Map<string, PlannedFileRewriteGroup<T>>();
    const groups: PlannedFileRewriteGroup<T>[] = [];
    for (const task of files) {
      const size = task.file.fileSize;
      const forced = !rewriteAll && forceRewrite?.(task);
      if (!rewriteAll && size >= min && size <= max && !forced) {
        continue;
      }
      const key = partition(task);
      let group = partitions.get(key);
      if (
        !group ||
        group.bytes + size > maxBytes ||
        group.tasks.length === maxFiles
      ) {
        group = { tasks: [task], bytes: size };
        partitions.set(key, group);
        groups.push(group);
      } else {
        group.tasks.push(task);
        group.bytes += size;
      }
      if (forced) {
        group.forced = true;
      }
    }
    const eligible = rewriteAll
      ? groups
      : groups.filter(
          ({ tasks, bytes, forced }) =>
            bytes > max ||
            (tasks.length > 1 &&
              (tasks.length >= minFiles || bytes > target)) ||
            forced === true,
        );
    const selected =
      limit === undefined ? eligible : limitRewriteGroups(eligible, limit);
    return compare ? selected.sort(compare) : selected;
  };
}
