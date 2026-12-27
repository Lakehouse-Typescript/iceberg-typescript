import { PositionSet } from '../../deletes/position-set.js';
import type { FileIO } from '../../io/files/file-io.js';
import { schemaFor, type TableMetadata } from '../../metadata/index.js';
import { bindScanPredicate, type Predicate } from '../../predicate/index.js';
import { scanResult } from '../../scan/output/snapshot.js';
import type { FileScanTask, ScanOptions } from '../../scan/index.js';
import { predicateColumns } from '../rows/projection.js';
import type { Positions } from './types.js';

interface Matches {
  task: FileScanTask;
  prefix: bigint;
  values: PositionSet;
}

function expandPrefix(entry: Matches) {
  for (let i = 0n; i < entry.prefix; i++) {
    entry.values.add(i);
  }
  entry.prefix = 0n;
}

export async function matchDeletePositions(
  io: FileIO,
  table: TableMetadata,
  read: ScanOptions,
  where: Predicate,
): Promise<{ count: bigint; paths: Set<string> } |
  { count: bigint; positions: Positions }> {
  const schema = schemaFor(table);
  const predicate = bindScanPredicate(schema, where);
  const matches = new Map<string, Matches>();
  // Evaluate after the scan. Partition and file statistics may be incomplete.
  const scan = scanResult<never>(io, table, {
    ...read, ...predicateColumns(schema, predicate),
  }, {
    positioned: true,
    row(row, task, position) {
      if (predicate.evaluate(row) !== true) {
        return;
      }
      const { path } = task.file;
      let entry = matches.get(path);
      if (!entry) {
        entry = { task, prefix: 0n, values: new PositionSet() };
        matches.set(path, entry);
      }
      // A full-file delete needs only a count. A gap (including a previously
      // deleted row) requires the exact physical positions instead.
      if (entry.values.size === 0 && position === entry.prefix) {
        entry.prefix++;
      } else {
        if (entry.prefix) {
          expandPrefix(entry);
        }
        entry.values.add(position);
      }
      return undefined;
    },
  });
  for await (const _ of scan) {
    /* The output collects positions as the reader delivers rows. */
  }
  let count = 0n;
  let wholeFiles = true;
  for (const { task, prefix, values } of matches.values()) {
    const size = prefix + BigInt(values.size);
    count += size;
    wholeFiles &&= size === task.file.recordCount;
  }
  if (wholeFiles) {
    return { count, paths: new Set(matches.keys()) };
  }
  for (const entry of matches.values()) {
    expandPrefix(entry);
  }
  return { count, positions: matches };
}
