import { PositionSet } from '../../deletes/position-set.js';
import type { FileIO } from '../../io/files/file-io.js';
import { schemaFor, type TableMetadata } from '../../metadata/index.js';
import { bindScanPredicate, type Predicate } from '../../predicate/index.js';
import type { IntegerRange } from '../../predicate/expression/types.js';
import type { ScanOutput } from '../../scan/output/index.js';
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

function integerMatches(
  { lower, upper }: IntegerRange,
  add: (task: FileScanTask, position: bigint) => void,
  signal: AbortSignal | undefined,
): NonNullable<ScanOutput<never, FileScanTask>['positionedColumns']> {
  return (source, task, start, exclusions) => {
    const values: unknown[] = [];
    for (let offset = 0; offset < source.rowCount; offset += 4096) {
      signal?.throwIfAborted();
      const length = Math.min(4096, source.rowCount - offset);
      const mask = exclusions?.(offset, length)?.mask;
      // Keep masked values in the buffer so the index is a physical offset.
      values.length = 0;
      source.appendTo([values], length);
      for (let i = 0; i < length; i++) {
        const value = values[i];
        if (typeof value === 'number' && value >= lower && value < upper &&
            !mask?.[i]) {
          add(task, start + BigInt(offset + i));
        }
      }
    }
  };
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
  function add(task: FileScanTask, position: bigint) {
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
  }
  const range = predicate.integerRange;
  const integer = range && schema.fields.some(
    (field) => field.id === range.id && field.type === 'int',
  );
  // Evaluate after the scan. Partition and file statistics may be incomplete.
  const scan = scanResult<never>(io, table, {
    ...read, ...predicateColumns(schema, predicate),
  }, {
    positioned: true,
    ...(integer && {
      positionedColumns: integerMatches(range, add, read.signal),
    }),
    row(row, task, position) {
      if (predicate.evaluate(row) === true) {
        add(task, position);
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
