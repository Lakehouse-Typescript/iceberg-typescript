import type { ContentFileDescriptor } from '../../manifests/index.js';
import type { LongLike } from '../../metadata/index.js';
import { asLong } from '../../metadata/index.js';
import { IcebergError } from '../../errors.js';
import { retainEmptyScanContext } from '../tasks/context.js';
import type { FileScanTask, FileScanRange } from './plan-types.js';

export function parquetSplitOffsets(
  file: ContentFileDescriptor,
): readonly bigint[] | undefined {
  const offsets = file.splitOffsets;
  if (
    file.format !== 'PARQUET' ||
    file.columnFiles?.length ||
    !offsets?.length
  ) {
    return;
  }
  let previous = 3n;
  for (const offset of offsets) {
    if (
      typeof offset !== 'bigint' ||
      offset <= previous ||
      offset >= file.fileSize
    ) {
      return;
    }
    previous = offset;
  }
  return offsets;
}

export function splitScanTasks(
  tasks: readonly FileScanTask[],
  targetSize: LongLike,
): FileScanTask[] {
  const target = asLong(targetSize, 'target split size');
  if (target <= 0n) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'Target split size must be positive',
    );
  }
  const splits = tasks.flatMap((task) => {
    const { file } = task;
    if (task.range || file.fileSize <= target) {
      return [task];
    }
    const offsets = parquetSplitOffsets(file);
    if (!offsets || offsets.length < 2) {
      return [task];
    }
    const ranges: FileScanRange[] = [];
    let start = 0n;
    let end = 0n;
    for (const boundary of [...offsets.slice(1), file.fileSize]) {
      if (end > start && boundary - start > target) {
        ranges.push({ start, length: end - start });
        start = end;
      }
      end = boundary;
    }
    if (!ranges.length) {
      return [task];
    }
    ranges.push({ start, length: end - start });
    return ranges.map((range) => ({ ...task, range }));
  });
  return retainEmptyScanContext(tasks, splits);
}
