import type { FileIO } from '../io/files/file-io.js';
import { isBuiltInLocalRead } from '../io/local/file-io.js';
import { selectSnapshot } from '../metadata/index.js';
import type { TableMetadata } from '../metadata/index.js';
import type { Predicate } from '../predicate/index.js';
import { scanManifestCacheFor } from './metadata/manifest-cache.js';
import { hasAvroReadLimits } from '../io/read/limits.js';
import { checkConcurrency } from './planning/options.js';
import type { CountRowsOptions, ScanOptions } from './planning/options.js';
import { countingOutput } from './output/index.js';
import type { ScanOutput } from './output/index.js';
import { countLocalManifestList } from './planning/manifest-row-counts.js';
import { scanSchema } from './planning/manifest-pruning.js';
import type { FileScanTask, PlanOptions } from './planning/index.js';
import { cancellableScan } from './row-stream.js';
import { scanResult } from './output/snapshot.js';

export async function countScanRows<Options extends CountRowsOptions>(
  options: Options,
  open: (
    options: Options & Pick<ScanOptions, 'columns'>,
    output: ScanOutput<never>,
  ) => AsyncGenerator<never, void, unknown>,
): Promise<bigint> {
  let count = 0n;
  const settings = {
    ...options,
    columns: [],
    lineage: options.filter && options.lineage,
    limit: undefined,
  };
  const scan = cancellableScan(settings, (scoped) =>
    open(
      scoped,
      countingOutput(scoped.signal, (rows) => {
        count += rows;
      }),
    ),
  );
  for await (const _ of scan) {
    /* The output accumulates the count. */
  }
  return count;
}

export async function countRowsByFile(
  io: FileIO,
  metadata: TableMetadata,
  options: PlanOptions & Pick<ScanOptions, 'orc'>,
  where: Predicate,
): Promise<Map<string, { task: FileScanTask; matches: bigint }>> {
  const files = new Map<string, { task: FileScanTask; matches: bigint }>();
  let matches = 0n;
  const settings: ScanOptions = {
    ...options,
    where,
    columns: [],
    ...(options.orc && { orc: { ...options.orc, missingKey: 'error' } }),
  };
  const scan = cancellableScan(settings, (scoped) => {
    const counter = countingOutput(scoped.signal, (rows) => {
      matches += rows;
    });
    return scanResult(io, metadata, scoped, {
      ...counter,
      finishTask(task) {
        counter.finish?.();
        if (matches === 0n) {
          return;
        }
        const entry = files.get(task.file.path);
        if (entry) {
          entry.matches += matches;
        } else {
          files.set(task.file.path, { task, matches });
        }
        matches = 0n;
      },
    });
  });
  for await (const _ of scan) {
    /* The output accumulates the counts per file. */
  }
  return files;
}

export function countRows(
  io: FileIO,
  metadata: TableMetadata,
  options: CountRowsOptions = {},
): Promise<bigint> {
  const scan = () =>
    countScanRows(options, (settings, output) =>
      scanResult(io, metadata, settings, output),
    );
  const cache = scanManifestCacheFor(metadata);
  if (
    !cache ||
    options.verifyManifests ||
    hasAvroReadLimits(options.readLimits) ||
    options.readLimits?.inFlightReadBytes !== undefined ||
    options.where ||
    options.filter ||
    options.metricsReporter !== undefined ||
    options.signal !== undefined ||
    options.encryption !== undefined ||
    !isBuiltInLocalRead(io, io.read)
  ) {
    return scan();
  }
  try {
    checkConcurrency('fileConcurrency', options.fileConcurrency);
    checkConcurrency('rowGroupConcurrency', options.rowGroupConcurrency);
    if (
      options.snapshotId === undefined &&
      options.ref === undefined &&
      options.asOf === undefined
    ) {
      const cached = cache.currentRowCount();
      if (cached !== undefined) {
        return cached;
      }
    }
    const snapshot = selectSnapshot(metadata, options);
    if (!snapshot) {
      return Promise.resolve(0n);
    }
    const path = snapshot['manifest-list'];
    if (
      metadata['format-version'] <= 3 &&
      path &&
      snapshot['key-id'] === undefined
    ) {
      scanSchema(metadata, snapshot, options);
      const rows = countLocalManifestList(io, metadata, snapshot, path, cache);
      if (rows === undefined) {
        return scan();
      }
      return typeof rows === 'bigint'
        ? Promise.resolve(rows)
        : rows.then((value) => value ?? scan());
    }
    return scan();
  } catch (error) {
    return Promise.reject(error);
  }
}
