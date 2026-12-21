import { isDeepStrictEqual } from 'node:util';
import { IcebergError } from '../../errors.js';
import type { WritableFileIO } from '../../io/files/file-io.js';
import type { Field, TableMetadata } from '../../metadata/index.js';
import type { BoundPredicate } from '../../predicate/index.js';
import type { ScanOptions } from '../../scan/planning/options.js';
import type { FileScanTask } from '../../scan/planning/plan-types.js';
import { scanRowsWithPosition } from '../../scan/index.js';
import { primitiveValue } from '../../values/index.js';

import type { ReadonlyRow } from '../../rows/index.js';

export interface ColumnPatch {
  fixedColumns?: readonly string[];
  apply(row: ReadonlyRow): Promise<ReadonlyRow>;
}

function sameValue(field: Field, before: unknown, after: unknown): boolean {
  if (isDeepStrictEqual(before, after)) {
    return true;
  }
  const { type } = field;
  if (
    before == null ||
    after == null ||
    typeof type !== 'string' ||
    type === 'file' ||
    type === 'variant' ||
    type === 'unknown'
  ) {
    return false;
  }
  const left = primitiveValue(type, before);
  const right = primitiveValue(type, after);
  return left instanceof Uint8Array && right instanceof Uint8Array
    ? Buffer.from(left).equals(Buffer.from(right))
    : Object.is(left, right);
}

interface ColumnRead {
  io: WritableFileIO;
  table: TableMetadata;
  patch: ColumnPatch;
  read: ScanOptions;
  predicate: BoundPredicate;
  fields: ReadonlyMap<string, Field>;
  protectedNames: ReadonlySet<string>;
  sequence: Field;
  timestamp: Field;
}

async function rowChanges({ fields, patch }: ColumnRead, row: ReadonlyRow) {
  const result = await patch.apply(row);
  return Object.entries(result).filter(([name, value]) => {
    const field = fields.get(name);
    if (!field) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        `Unknown update column ${name}`,
      );
    }
    return !sameValue(field, row[name], value);
  });
}

export async function readAlignedRows(
  settings: ColumnRead,
  task: FileScanTask,
) {
  const { io, table, read, predicate, protectedNames, sequence,
    timestamp, patch } =
    settings;
  const { file } = task;
  if (file.recordCount > 0xffffffffn) {
    throw new IcebergError(
      'DATA_SIZE_LIMIT',
      `Too many physical rows in ${file.path} for an aligned column file`,
    );
  }
  const positions = new Set<bigint>();
  const changed = new Set<string>();
  const input: (ReadonlyRow | null)[] = [];
  let position = 0n;
  function fillUntil(end: bigint) {
    for (; position < end; position++) {
      positions.add(position);
      input.push(null);
    }
  }
  for await (const { row, position: index } of scanRowsWithPosition(
    io,
    table,
    { ...read, lineage: true },
    [task],
    true,
  )) {
    if (index < position || index >= file.recordCount) {
      throw new IcebergError(
        'CORRUPT_DATA',
        `Unexpected physical row position in ${file.path}`,
      );
    }
    fillUntil(index);
    const update = predicate.evaluate(row) === true
      ? await rowChanges(settings, row)
      : undefined;
    for (const [name] of update ?? []) {
      if (protectedNames.has(name)) {
        if (patch.fixedColumns) {
          return null;
        }
        throw new IcebergError(
          'INVALID_ARGUMENT',
          `Column-file update changes partition or sort source ${name}`,
        );
      }
      changed.add(name);
    }
    input.push(
      update?.length
        ? {
            ...row, ...Object.fromEntries(update),
            [sequence.name]: null, [timestamp.name]: null,
          }
        : {
            ...row,
            [sequence.name]: row[sequence.name] ?? task.dataSequenceNumber,
            [timestamp.name]:
              row[timestamp.name] ?? task.snapshotTimestamp ?? null,
          },
    );
    position++;
  }
  return { changed, input, positions, fillUntil };
}
