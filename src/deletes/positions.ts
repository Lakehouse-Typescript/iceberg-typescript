import type { FileScanTask } from '../scan/planning/index.js';

export type PositionsByFile = Map<
  string,
  { task: FileScanTask; values: Set<bigint> }
>;

export function recordPosition(
  positions: PositionsByFile,
  task: FileScanTask,
  position: bigint,
): void {
  const path = task.file.path;
  let entry = positions.get(path);
  if (!entry) {
    entry = { task, values: new Set() };
    positions.set(path, entry);
  }
  entry.values.add(position);
}
