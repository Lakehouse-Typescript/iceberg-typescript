import {
  hasLegacySpecs, recoverLegacySpecs,
} from '../../manifests/legacy-specs.js';
import { mainBranch } from '../../metadata/schema/values.js';
import { ManifestContent } from '../../manifests/wire.js';
import { IcebergError } from '../../errors.js';
import type { FileIO } from '../../io/files/file-io.js';
import { withReadBudget } from '../../io/read/budget.js';
import {
  EntryStatus,
  loadManifest,
  manifestKey,
  readManifest,
} from '../../manifests/index.js';
import type { ManifestFile } from '../../manifests/index.js';
import {
  snapshotsById,
  asLong,
  isSnapshotAncestor,
  schemaFor,
  selectSnapshot,
  snapshotAncestors,
  partitionSpecsById,
  storedSnapshotRef,
} from '../../metadata/index.js';
import type {
  LongLike, PartitionSpec, Snapshot, TableMetadata,
} from '../../metadata/index.js';
import type { ScanFilter, ScanOptions } from '../planning/options.js';
import type { Row } from '../../rows/index.js';
import type { ReadLimits } from '../../io/read/limits.js';
import { dataPruning } from '../planning/manifest-pruning.js';
import { taskWithDeletes } from '../planning/manifest-read-plan.js';
import {
  inlineManifestFile,
  loadSnapshotManifests,
} from '../../manifests/snapshot-manifests.js';
import { toPlannedFile } from '../planning/planned-file.js';
import type {
  FileScanTask,
  ManifestPlanCounts,
  PlanOptions,
} from '../planning/index.js';
import {
  hasAvroRowIdAllocations, verifyAvroRowIdAllocations,
} from '../planning/verify-row-ids.js';
export { scanAppends, validateIncrementalAppendOptions } from './appends.js';

export interface IncrementalAppendPlanOptions extends Pick<
  PlanOptions,
  'where' | 'encryption' | 'caseSensitive' | 'functions' | 'readLimits'
    | 'verifyManifests'
> {
  fromSnapshotExclusive?: LongLike | string;
  fromSnapshotInclusive?: LongLike | string;
  toSnapshot?: LongLike | string;
  branch?: string;
}
export interface IncrementalAppendScanOptions<TRow extends object = Row>
  extends
    IncrementalAppendPlanOptions,
    Omit<
      Pick<ScanOptions<TRow>,
      | 'columns'
      | 'lineage'
      | 'orc'
      | 'signal'
      | 'fileConcurrency'
      | 'rowGroupConcurrency'
      | 'limit'
      | 'minRowsRequested'
      >,
      'filter'
    > {
  filter?: ScanFilter<TRow>;
}

function snapshotId(
  table: TableMetadata,
  value: LongLike | string,
  label: string,
): bigint {
  if (typeof value !== 'string') {
    return asLong(value, label);
  }
  const ref = storedSnapshotRef(table, value);
  if (!ref || ref.type !== 'tag') {
    throw new IcebergError('INVALID_ARGUMENT', `Unknown snapshot tag ${value}`);
  }
  return ref['snapshot-id'];
}

function snapshotsInRange(
  end: Snapshot,
  snapshots: ReadonlyMap<bigint, Snapshot>,
  lower: bigint | undefined,
  inclusive: boolean,
): Snapshot[] {
  if (!inclusive && lower === end['snapshot-id']) {
    return [];
  }
  const selected: Snapshot[] = [];
  for (const snapshot of snapshotAncestors(end, snapshots)) {
    selected.push(snapshot);
    if (
      lower !== undefined &&
      (inclusive ? snapshot['snapshot-id'] : snapshot['parent-snapshot-id']) ===
        lower
    ) {
      return selected.reverse();
    }
  }
  if (lower !== undefined) {
    throw new IcebergError(
      'INVALID_OPERATION',
      `Starting snapshot ${lower} is not an ancestor in the requested range`,
    );
  }
  return selected.reverse();
}

export function selectIncrementalSnapshots(
  table: TableMetadata,
  options: IncrementalAppendPlanOptions,
): Snapshot[] {
  const { fromSnapshotExclusive, fromSnapshotInclusive, toSnapshot, branch } =
    options;
  if (
    fromSnapshotExclusive !== undefined &&
    fromSnapshotInclusive !== undefined
  ) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'Choose one incremental start snapshot',
    );
  }
  const inclusive = fromSnapshotInclusive !== undefined;
  const start = fromSnapshotInclusive ?? fromSnapshotExclusive;
  const lower =
    start === undefined
      ? undefined
      : snapshotId(table, start, 'incremental start snapshot');
  const snapshots = snapshotsById(table);
  if (inclusive && (lower === undefined || !snapshots.has(lower))) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `Unknown inclusive start snapshot ${lower}`,
    );
  }
  if (
    branch !== undefined &&
    branch !== mainBranch &&
    storedSnapshotRef(table, branch)?.type !== 'branch'
  ) {
    throw new IcebergError('INVALID_ARGUMENT', `Unknown branch ${branch}`);
  }
  const head = selectSnapshot(
    table,
    branch === undefined ? {} : { ref: branch },
  );
  const upper =
    toSnapshot === undefined
      ? undefined
      : snapshotId(table, toSnapshot, 'incremental end snapshot');
  const end = upper === undefined ? head : snapshots.get(upper);
  if (!end) {
    if (upper !== undefined) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        `Unknown end snapshot ${upper}`,
      );
    }
    if (lower !== undefined) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        'An incremental start requires an end snapshot',
      );
    }
    return [];
  }
  if (
    branch !== undefined &&
    upper !== undefined &&
    !isSnapshotAncestor(head, snapshots, upper)
  ) {
    throw new IcebergError(
      'INVALID_OPERATION',
      `End snapshot ${upper} is not on branch ${branch}`,
    );
  }
  return snapshotsInRange(end, snapshots, lower, inclusive);
}

function appendFromManifest(
  io: FileIO,
  specs: ReadonlyMap<number, PartitionSpec>,
  pruning: ReturnType<typeof dataPruning>,
  appends: ReadonlyMap<bigint, Map<string, FileScanTask>>,
  counts: ManifestPlanCounts | undefined,
  readLimits: ReadLimits | undefined,
) {
  return async (
    manifest: ManifestFile,
    inline?: Uint8Array,
    origin?: bigint,
  ): Promise<void> => {
    if (counts) {
      counts.dataManifests++;
      if (inline) {
        counts.scannedDataManifests++;
      }
    }
    const spec = specs.get(manifest.partitionSpecId);
    if (!spec) {
      throw new IcebergError(
        'INVALID_METADATA',
        `Unknown manifest partition spec ${manifest.partitionSpecId}`,
      );
    }
    if (!pruning.manifest(manifest, spec)) {
      return;
    }
    if (counts && !inline) {
      counts.scannedDataManifests++;
    }
    const entries = inline
      ? readManifest(
          inline, { ...manifest, snapshotId: null }, spec, readLimits,
        )
      : (await loadManifest(io, manifest, spec, undefined, false, readLimits))
          .entries;
    for (const entry of entries) {
      if (entry.status !== EntryStatus.Added) {
        continue;
      }
      if (entry.snapshotId === null) {
        throw new IcebergError(
          'CORRUPT_DATA',
          `Missing snapshot ID for appended file ${entry.file.path}`,
        );
      }
      if (origin !== undefined && entry.snapshotId !== origin) {
        continue;
      }
      const tasks = appends.get(entry.snapshotId);
      if (!tasks) {
        continue;
      }
      if (!pruning.file(entry.file, spec)) {
        if (counts) {
          counts.skippedDataFiles++;
        }
        continue;
      }
      const path = entry.file.path;
      if (tasks.has(path)) {
        throw new IcebergError(
          'CORRUPT_DATA',
          `Duplicate appended file ${path} in snapshot ${entry.snapshotId}`,
        );
      }
      tasks.set(path, taskWithDeletes(toPlannedFile(entry, spec['spec-id'])));
    }
  };
}

export async function planIncrementalSnapshots(
  io: FileIO,
  table: TableMetadata,
  options: IncrementalAppendPlanOptions,
  snapshots: Snapshot[],
  counts?: ManifestPlanCounts,
): Promise<FileScanTask[]> {
  if (hasLegacySpecs(table)) {
    table = await recoverLegacySpecs(io, table, { ...options, snapshots });
  }
  io = withReadBudget(io, options.readLimits?.inFlightReadBytes);
  const pruning = dataPruning(
    table,
    schemaFor(table),
    options.where,
    options.caseSensitive,
    options.functions,
  );
  if (!snapshots.length) {
    return [];
  }
  const specs = partitionSpecsById(table);
  const appends = new Map(
    snapshots.map((snapshot) => [
      snapshot['snapshot-id'],
      new Map<string, FileScanTask>(),
    ]),
  );
  const seenInline = new Set<string>();
  const add = appendFromManifest(
    io, specs, pruning, appends, counts, options.readLimits,
  );
  for (const snapshot of snapshots) {
    if (
      snapshot['root-manifest'] ||
      snapshot['manifest-list'] ||
      snapshot['key-id'] !== undefined
    ) {
      const manifests = await loadSnapshotManifests(
        io,
        snapshot,
        table,
        options.encryption,
        options.readLimits,
      );
      if (options.verifyManifests && hasAvroRowIdAllocations(snapshot)) {
        await verifyAvroRowIdAllocations(
          io, manifests, specs, table['next-row-id'], options.readLimits,
        );
      }
      const seen = new Set<string>();
      for (const manifest of manifests) {
        // Inherited values can differ when the same manifest is appended again
        // in another snapshot.
        const key = manifestKey(manifest);
        if (
          (!snapshot['root-manifest'] &&
            manifest.snapshotId !== snapshot['snapshot-id']) ||
          seen.has(key) ||
          manifest.content !== ManifestContent.Data ||
          manifest.addedFilesCount === 0
        ) {
          continue;
        }
        seen.add(key);
        await add(
          manifest,
          undefined,
          snapshot['root-manifest'] ? snapshot['snapshot-id'] : undefined,
        );
      }
    } else {
      for (const path of snapshot.manifests ?? []) {
        if (seenInline.has(path)) {
          continue;
        }
        seenInline.add(path);
        const bytes = await io.read(path);
        await add(
          inlineManifestFile(
            path,
            bytes,
            snapshot['snapshot-id'],
            table,
            table['format-version'] === 4,
          ),
          bytes,
        );
      }
    }
  }
  return Array.from(appends.values()).flatMap((tasks) =>
    Array.from(tasks.values()),
  );
}

export function appendSnapshots(snapshots: readonly Snapshot[]): Snapshot[] {
  return snapshots.filter((snapshot) => {
    const operation = snapshot.summary?.operation;
    switch (operation) {
      case 'append':
        return true;
      case 'delete':
      case 'overwrite':
      case 'replace':
        return false;
      default:
        throw new IcebergError(
          'INVALID_OPERATION',
          `Cannot scan incremental appends through snapshot ${
            snapshot['snapshot-id']}: ${operation === undefined
              ? 'missing operation'
              : `unrecognized operation ${JSON.stringify(operation)}`}`,
        );
    }
  });
}

export async function planAppendFiles(
  io: FileIO,
  table: TableMetadata,
  options: IncrementalAppendPlanOptions = {},
  counts?: ManifestPlanCounts,
): Promise<FileScanTask[]> {
  return planIncrementalSnapshots(
    io,
    table,
    options,
    appendSnapshots(selectIncrementalSnapshots(table, options)),
    counts,
  );
}
