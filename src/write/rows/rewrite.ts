import type { Row } from '../../rows/index.js';
import { IcebergError } from '../../errors.js';
import type { ContentFileDescriptor } from '../../manifests/index.js';
import type { TableMetadata } from '../../metadata/index.js';
import type { Predicate } from '../../predicate/index.js';
import type { FileIO } from '../../io/files/file-io.js';
import type { ScanOptions } from '../../scan/planning/options.js';
import { planFiles } from '../../scan/planning/file-plans.js';
import type { FileScanTask, PlanOptions } from '../../scan/planning/index.js';
import { countRowsByFile } from '../../scan/index.js';
import { unusedDeletesAfterRemovingFiles } from '../index.js';

export function copyOnWrite(
  table: TableMetadata,
  operation: 'delete' | 'update' | 'merge',
): boolean {
  const key = `write.${operation}.mode`;
  const mode = (table.properties?.[key] ?? 'copy-on-write').toLowerCase();
  if (mode === 'copy-on-write') {
    return true;
  }
  if (mode !== 'merge-on-read') {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `Invalid property ${key}=${mode}`,
    );
  }
  if (table['format-version'] < 2) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      'Merge-on-read requires Iceberg v2 or later',
    );
  }
  return false;
}

export function copyPatchedRow(
  row: Readonly<Row>,
  patch: Readonly<Row>,
  sequence: string | undefined,
  timestamp?: string,
): Row {
  return {
    ...row, ...patch, ...(sequence && { [sequence]: null }),
    ...(timestamp && { [timestamp]: null }),
  };
}

export function patchScannedRow(
  row: Row,
  patch: Readonly<Row>,
  names: readonly string[],
  sequence?: string,
  timestamp?: string,
): Row {
  for (const name of names) {
    const value = patch[name];
    if (Object.hasOwn(row, name)) {
      row[name] = value;
    } else {
      Object.defineProperty(row, name, {
        value,
        enumerable: true,
        writable: true,
        configurable: true,
      });
    }
  }
  if (sequence) {
    row[sequence] = null;
  }
  if (timestamp) {
    row[timestamp] = null;
  }
  return row;
}

export async function planRowRewrite(
  io: FileIO,
  table: TableMetadata,
  options: PlanOptions & Pick<ScanOptions, 'orc'>,
  where: Predicate,
): Promise<
  | {
      files: { task: FileScanTask; matches: bigint }[];
      removed: ContentFileDescriptor[];
    }
  | undefined
> {
  const affected = await countRowsByFile(io, table, options, where);
  if (!affected.size) {
    return;
  }
  const files = [...affected.values()];
  const removed = files.map(({ task }) => task.file);
  if (files.some(({ task }) => task.deletes.length)) {
    for (const file of unusedDeletesAfterRemovingFiles(
      await planFiles(io, table, options),
      new Set(affected.keys()),
    )) {
      removed.push(file);
    }
  }
  return { files, removed };
}
