import { mayHaveAddedOrExistingFiles } from '../../../manifests/model.js';
import { ManifestContent } from '../../../manifests/wire.js';
import { catalogError } from '../../errors.js';
import type { FileIO } from '../../../io/files/file-io.js';
import { EntryStatus, loadManifest } from '../../../manifests/index.js';
import type { ContentFileDescriptor } from '../../../manifests/index.js';
import { partitionSpecsById, stringifyIcebergJson }
  from '../../../metadata/index.js';
import type { Snapshot, TableMetadata } from '../../../metadata/index.js';
import type {
  RestScanOptions,
} from './index.js';
import {
  loadSnapshotManifests,
} from '../../../manifests/snapshot-manifests.js';
import type {
  PlannedFile, ScanSourceTask,
} from '../../../scan/planning/index.js';

type LineageTask = Pick<
  ScanSourceTask, 'file' | 'specId' | 'dataSequenceNumber' | 'snapshotTimestamp'
>;

interface FileLineage {
  firstRowId: bigint | null;
  dataSequenceNumber: bigint | null;
  snapshotTimestamp: bigint | null;
}

type LineageLookup = (task: LineageTask) => Promise<FileLineage | undefined>;

function identityKey(file: ContentFileDescriptor, specId: number): string {
  return stringifyIcebergJson([
    file.path,
    specId,
    file.format,
    file.fileSize,
    file.recordCount,
  ]);
}

function matchLineage(
  candidates: readonly FileLineage[],
  { file, dataSequenceNumber }: LineageTask,
  appends: boolean,
): FileLineage | undefined {
  let match: FileLineage | undefined;
  for (const candidate of candidates) {
    if (
      (file.firstRowId != null && file.firstRowId !== candidate.firstRowId) ||
      (dataSequenceNumber !== undefined &&
        dataSequenceNumber !== candidate.dataSequenceNumber)
    ) {
      continue;
    }
    if (match && (!appends ||
      match.firstRowId !== candidate.firstRowId ||
      match.dataSequenceNumber !== candidate.dataSequenceNumber ||
      match.snapshotTimestamp !== candidate.snapshotTimestamp)) {
      return;
    }
    match = candidate;
  }
  return match;
}

export function restFileLineage(
  io: FileIO,
  metadata: TableMetadata,
  snapshot: Snapshot,
  options: RestScanOptions,
  tasks: readonly LineageTask[],
  recoverFirstRowId: boolean,
  appends?: () => Promise<readonly PlannedFile[]>,
): LineageLookup {
  async function load(): Promise<Map<string, FileLineage[]>> {
    options.signal?.throwIfAborted();
    const wanted = new Set<string>();
    const wantedPaths = new Set<string>();
    const wantedSpecs = new Set<number>();
    for (const task of tasks) {
      const needsTimestamp = metadata['format-version'] === 4 &&
        task.file.firstRowId != null && task.snapshotTimestamp === undefined;
      if (!needsTimestamp && (task.file.firstRowId == null
        ? !recoverFirstRowId
        : task.dataSequenceNumber !== undefined)) {
        continue;
      }
      wanted.add(identityKey(task.file, task.specId));
      wantedPaths.add(task.file.path);
      wantedSpecs.add(task.specId);
    }
    const lineage = new Map<string, FileLineage[]>();
    const remember = (
      file: ContentFileDescriptor,
      specId: number,
      sequence: bigint | null,
      timestamp: bigint | null | undefined,
    ): void => {
      if (!wantedPaths.has(file.path)) {
        return;
      }
      const key = identityKey(file, specId);
      if (!wanted.has(key)) {
        return;
      }
      const entry = {
        firstRowId: file.firstRowId ?? null,
        dataSequenceNumber: sequence,
        snapshotTimestamp: timestamp ?? null,
      };
      const previous = lineage.get(key);
      if (previous) {
        previous.push(entry);
      } else {
        lineage.set(key, [entry]);
      }
    };
    if (appends) {
      const legacySnapshots = new Set(
        (metadata.snapshots ?? [])
          .filter((snapshot) => snapshot['first-row-id'] === undefined)
          .map((snapshot) => snapshot['snapshot-id']),
      );
      for (const item of await appends()) {
        if (item.file.firstRowId != null ||
          (item.snapshotId !== null && legacySnapshots.has(item.snapshotId))) {
          remember(
            item.file, item.specId, item.dataSequenceNumber,
            item.snapshotTimestamp,
          );
        }
      }
    } else {
      const specs = partitionSpecsById(metadata);
      for (const manifest of await loadSnapshotManifests(
        io,
        snapshot,
        metadata,
        options.encryption,
        options.readLimits,
      )) {
        if (
          manifest.content !== ManifestContent.Data ||
          !wantedSpecs.has(manifest.partitionSpecId) ||
          !mayHaveAddedOrExistingFiles(manifest)
        ) {
          continue;
        }
        const spec = specs.get(manifest.partitionSpecId);
        if (!spec) {
          throw catalogError(
            'INVALID_METADATA',
            'Unknown partition spec ' +
              manifest.partitionSpecId +
              ' for ' +
              manifest.path,
          );
        }
        options.signal?.throwIfAborted();
        const { entries } = await loadManifest(
          io, manifest, spec, undefined, false, options.readLimits,
        );
        for (const entry of entries) {
          if (entry.status !== EntryStatus.Deleted &&
            entry.file.firstRowId != null) {
            remember(
              entry.file, manifest.partitionSpecId, entry.dataSequenceNumber,
              entry.snapshotTimestamp,
            );
          }
        }
      }
    }
    options.signal?.throwIfAborted();
    return lineage;
  }

  let lineage: ReturnType<typeof load> | undefined;
  return async (task) => {
    lineage ??= load();
    const { file, specId } = task;
    const candidates = (await lineage).get(identityKey(file, specId));
    return candidates && matchLineage(candidates, task, appends !== undefined);
  };
}

export async function restoreRestFileLineage(
  tasks: readonly ScanSourceTask[],
  lookup: LineageLookup | undefined,
  recoverFirstRowId: boolean,
  timestamps: boolean,
): Promise<readonly ScanSourceTask[]> {
  let restored: ScanSourceTask[] | undefined;
  for (const [index, task] of tasks.entries()) {
    const { file } = task;
    const needsId = recoverFirstRowId && file.firstRowId == null;
    const needsTimestamp = timestamps &&
      file.firstRowId != null && task.snapshotTimestamp === undefined;
    if ((!needsId && !needsTimestamp) || file.recordCount === 0n) {
      continue;
    }
    const lineage = await lookup?.(task);
    if (!lineage) {
      const missing = needsId
        ? 'the first row ID needed for row lineage'
        : 'the snapshot timestamp needed for row lineage';
      throw catalogError(
        'INVALID_RESPONSE',
        `Remote scan plan omitted ${missing} in ${file.path}`,
      );
    }
    if (lineage.firstRowId === null) {
      continue;
    }
    const { firstRowId, dataSequenceNumber, snapshotTimestamp } = lineage;
    (restored ??= tasks.slice())[index] = {
      ...task,
      file: { ...file, firstRowId },
      ...(dataSequenceNumber !== null && { dataSequenceNumber }),
      ...(timestamps && { snapshotTimestamp }),
    };
  }
  return restored ?? tasks;
}
