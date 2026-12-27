import { PositionSet } from './position-set.js';
import type { FileScanTask } from '../scan/planning/index.js';

export type PositionsByFile = Map<
  string,
  { task: FileScanTask; values: PositionSet }
>;

export function recordPosition(
  positions: PositionsByFile,
  task: FileScanTask,
  position: bigint,
): void {
  const path = task.file.path;
  let entry = positions.get(path);
  if (!entry) {
    entry = { task, values: new PositionSet() };
    positions.set(path, entry);
  }
  entry.values.add(position);
}
