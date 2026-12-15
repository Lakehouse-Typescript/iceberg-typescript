import { asLong, type TableMetadata } from '../../../metadata/index.js';
import type { ScanSourceTask } from '../../../scan/planning/index.js';
import { catalogError } from '../../errors.js';

const defaultSplitTargetSize = 128n * 1024n * 1024n;
const defaultOpenFileCost = 4n * 1024n * 1024n;
const defaultSplitLookback = 10n;

export function groupRestTasks(
  tasks: readonly ScanSourceTask[],
  metadata: TableMetadata,
): ScanSourceTask[][] {
  const targetSize = readSplitSetting(
    metadata.properties,
    'read.split.target-size',
    defaultSplitTargetSize,
  );
  const openFileCost = readSplitSetting(
    metadata.properties,
    'read.split.open-file-cost',
    defaultOpenFileCost,
  );
  const lookback = readSplitSetting(
    metadata.properties,
    'read.split.planning-lookback',
    defaultSplitLookback,
  );
  if (
    targetSize <= 0n || openFileCost < 0n ||
    lookback < 1n || lookback > 0x7fffffffn
  ) {
    throw catalogError(
      'INVALID_ARGUMENT', 'Invalid Iceberg scan split settings',
    );
  }

  const bins: { weight: bigint; tasks: ScanSourceTask[] }[] = [];
  const groups: ScanSourceTask[][] = [];
  for (const task of tasks) {
    const deleteBytes = task.deletes.reduce(
      (sum, deletion) => sum + (
        deletion.file.format === 'PUFFIN'
          ? deletion.file.contentSize ?? deletion.file.fileSize
          : deletion.file.fileSize
      ),
      0n,
    );
    const minimum = BigInt(1 + task.deletes.length) * openFileCost;
    const bytes = task.file.fileSize + deleteBytes;
    const weight = bytes > minimum ? bytes : minimum;
    let bin = bins.find((candidate) => candidate.weight + weight <= targetSize);
    if (!bin) {
      bin = { weight: 0n, tasks: [] };
      bins.push(bin);
    }
    bin.weight += weight;
    bin.tasks.push(task);
    if (bins.length > Number(lookback)) {
      let largest = 0;
      for (let index = 1; index < bins.length; index++) {
        const candidate = bins[index];
        const largestBin = bins[largest];
        if (candidate && largestBin && candidate.weight > largestBin.weight) {
          largest = index;
        }
      }
      const [completed] = bins.splice(largest, 1);
      if (completed) {
        groups.push(completed.tasks);
      }
    }
  }
  groups.push(...bins.map(({ tasks: group }) => group));
  return groups;
}

function readSplitSetting(
  properties: Readonly<Record<string, string>> | undefined,
  key: string,
  fallback: bigint,
): bigint {
  const raw = properties?.[key];
  return raw === undefined ? fallback : asLong(raw, key);
}
