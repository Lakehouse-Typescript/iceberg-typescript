import { v4VectorDataLocations } from '../../manifests/v4/types.js';
import { ManifestContent } from '../../manifests/wire.js';
import { requireManifestPartitionSpec } from
  '../../manifests/partition-spec.js';
import { IcebergError } from '../../errors.js';
import {
  fileReadSignal,
  readSignalSource,
  readWholeFile,
} from '../../io/files/file-io.js';
import type { FileIO } from '../../io/files/file-io.js';
import {
  isBuiltInLocalRead,
} from '../../io/local/file-io.js';
import {
  colocatedDeletionFile,
  EntryStatus,
  FileContent,
  referencedPositionDeletePath,
} from '../../manifests/model.js';
import { readManifestList, validateSnapshotManifestList }
  from '../../manifests/avro/manifest-list.js';
import {
  hasAvroRowIdAllocations, verifyAvroRowIdAllocations,
} from './verify-row-ids.js';
import { readManifestBatches } from '../../manifests/read-batches.js';
import type {
  ContentFile, ManifestFile, ManifestReadDescriptor, NormalizedManifestEntry,
} from '../../manifests/index.js';
import { validateSnapshotOperation } from '../../metadata/snapshot/index.js';
import { isUnpartitioned, partitionSpecsById, specsFor }
  from '../../metadata/index.js';
import type {
  PartitionSpec,
  Schema,
  Snapshot,
  TableMetadata,
} from '../../metadata/index.js';
import type { ScanDeleteIndex } from './delete-index.js';
import { readSharedManifestList } from '../metadata/manifest-cache.js';
import { copyManifestDataFile } from '../metadata/manifest-file-copy.js';
import type { ScanManifestCache } from '../metadata/manifest-cache.js';
import type { manifestFilters } from './manifest-filters.js';
import { planIdentityRange } from './identity-range.js';
import { sourceTypeChangesForPlan } from './scan-schema.js';
import {
  inlineManifestReads,
  listedManifestReads,
  projectManifestMetrics,
} from './manifest-readers.js';
import type {
  LoadedPlanningManifest,
  ManifestCapture,
  PlanningManifestRead,
} from './manifest-readers.js';
import type {
  FileScanTask,
  ManifestPlanCounts,
  PlannedFile,
  PlanOptions,
} from './plan-types.js';
import {
  readRootManifest,
  loadSnapshotManifests,
  recoverListedLegacyManifestSpecs,
} from '../../manifests/snapshot-manifests.js';
import type { V4ManifestRead } from '../../manifests/v4/read-tree.js';
import { toPlannedFile } from './planned-file.js';
import { remoteManifestListCache } from './manifest-list-cache.js';
import { bytesPerKibibyte } from '../../units/bytes.js';

const maxRemoteManifestListBytes = 128 * bytesPerKibibyte;

export async function planningManifestList(
  io: FileIO,
  metadata: TableMetadata,
  snapshot: Snapshot,
  options: PlanOptions,
  cache: ScanManifestCache | undefined,
  shareLocal = false,
): Promise<ManifestFile[]> {
  const path = snapshot['manifest-list'];
  const remote = !options.readLimits && !options.encryption &&
    snapshot['key-id'] === undefined
    ? remoteManifestListCache(io, metadata) : undefined;
  if ((!cache && !remote) || !path) {
    return loadSnapshotManifests(
      io, snapshot, metadata, options.encryption, options.readLimits,
    );
  }
  const cached = cache?.list(snapshot);
  if (cached) {
    return recoverListedLegacyManifestSpecs(io, cached, metadata);
  }
  const legacy = metadata['format-version'] === 4;
  if (cache && shareLocal && !legacy) {
    return readSharedManifestList(io, path, readManifestList, (entry) => {
      validateSnapshotManifestList(snapshot, entry.value);
      cache.rememberSharedList(snapshot, entry);
      return recoverListedLegacyManifestSpecs(io, entry.value, metadata);
    });
  }
  fileReadSignal(io)?.throwIfAborted();
  const previous = remote?.entry;
  const bytes = previous?.snapshot === snapshot ? previous.bytes :
    await readWholeFile(io, path);
  const manifests = readManifestList(bytes, legacy);
  validateSnapshotManifestList(snapshot, manifests);
  if (remote && bytes.byteLength <= maxRemoteManifestListBytes &&
      previous?.snapshot !== snapshot) {
    remote.entry = { snapshot, bytes };
  }
  cache?.rememberList(snapshot, manifests, bytes.byteLength);
  return recoverListedLegacyManifestSpecs(io, manifests, metadata);
}

function recordSkippedFiles(
  counts: ManifestPlanCounts, files: number | undefined,
): void {
  if (files === undefined) {
    counts.unknownPrunedDataFiles = true;
  } else {
    counts.skippedDataFilesInManifests =
      (counts.skippedDataFilesInManifests ?? 0) + files;
  }
}

function manifestFilter(
  specs: ReadonlyMap<number, PartitionSpec>,
  pruning: ReturnType<typeof manifestFilters> | undefined,
  capturing: boolean,
  counts: ManifestPlanCounts | undefined,
) {
  return (manifest: ManifestFile): PartitionSpec | undefined => {
    const data = manifest.content === ManifestContent.Data;
    if (counts) {
      counts[data ? 'dataManifests' : 'deleteManifests']++;
    }
    const { addedFilesCount: added, existingFilesCount: existing } = manifest;
    if (added === 0 && existing === 0) {
      return;
    }
    const spec = requireManifestPartitionSpec(
      specs, manifest.partitionSpecId,
    );
    if (pruning && (data || (!capturing && !isUnpartitioned(spec))) &&
        !pruning.manifest(manifest, spec)) {
      if (counts && data) {
        const files = added == null || existing == null
          ? undefined : added + existing;
        recordSkippedFiles(counts, files);
      }
      return;
    }
    if (counts) {
      counts[data ? 'scannedDataManifests' : 'scannedDeleteManifests']++;
    }
    return spec;
  };
}

async function deferredV4Reads(
  io: FileIO,
  reads: readonly V4ManifestRead[],
  metadata: TableMetadata,
  select: ReturnType<typeof manifestFilter>,
  projection: ReturnType<typeof projectManifestMetrics>,
  cache: ScanManifestCache | undefined,
) {
  const deletes: ManifestReadDescriptor[] = [];
  for await (const group of readManifestBatches(io, reads.filter(
    (read) => read.content === ManifestContent.Deletes,
  ))) {
    deletes.push(...group);
  }
  const manifests = listedManifestReads(
    deletes, metadata, select, projection, cache, undefined, false,
  );
  const data = reads.filter((read) => read.content === ManifestContent.Data);
  const dataProjection = manifests.length > 0
    ? {
        ...projection,
        omitDataMetrics: false,
        projectedRead: undefined,
        emptyStats: false,
      }
    : projection;
  async function* readData(): AsyncGenerator<
    LoadedPlanningManifest, void, unknown
  > {
    for await (const group of readManifestBatches(io, data, 1)) {
      const selected = listedManifestReads(
        group, metadata, select, dataProjection, cache, undefined, false,
      );
      yield* readManifestBatches(io, selected, 1);
    }
  }
  return { manifests, readData };
}

function verifySnapshotSummary(
  metadata: TableMetadata, snapshot: Snapshot, options: PlanOptions,
): void {
  if (
    options.verifyManifests && metadata['format-version'] === 2 &&
    (snapshot['sequence-number'] ?? 0n) > 0n
  ) {
    validateSnapshotOperation(
      snapshot.summary?.operation, snapshot['snapshot-id'],
    );
  }
}

function planningPruning(
  metadata: TableMetadata,
  schema: Schema,
  options: PlanOptions,
  sourceTypeChanges: () => ReadonlySet<number>,
  scanProjection: boolean,
) {
  const { where } = options;
  if (!where) {
    return;
  }
  if (scanProjection) {
    const identity = planIdentityRange(
      metadata, schema, specsFor(metadata), options, sourceTypeChanges,
    );
    if (identity) {
      return identity.pruning;
    }
  }
  return import('./manifest-filters.js')
    .then(({ filtersForPlanningPredicate }) => filtersForPlanningPredicate(
      metadata, schema, where, options, sourceTypeChanges,
    ));
}

export async function prepareManifestPlanning(
  io: FileIO,
  metadata: TableMetadata,
  snapshot: Snapshot,
  schema: Schema,
  options: PlanOptions,
  {
    counts, manifestList, cache, capture, scanProjection = false,
    sourceTypeChanges = sourceTypeChangesForPlan(metadata, schema),
    pruning: knownPruning, deferV4Data = false,
  }: {
    counts?: ManifestPlanCounts | undefined;
    manifestList?: ManifestFile[] | undefined;
    cache?: ScanManifestCache | undefined;
    capture?: ManifestCapture | undefined;
    scanProjection?: boolean;
    sourceTypeChanges?: (() => ReadonlySet<number>) | undefined;
    pruning?: ReturnType<typeof manifestFilters> | undefined;
    deferV4Data?: boolean;
  },
) {
  verifySnapshotSummary(metadata, snapshot, options);
  const planned = knownPruning ?? planningPruning(
    metadata, schema, options, sourceTypeChanges, scanProjection,
  );
  const pruning = planned instanceof Promise ? await planned : planned;
  const projection = projectManifestMetrics(
    metadata, schema, options, pruning, capture, scanProjection,
    counts && (() => { counts.skippedDataFiles++; }),
  );
  const specs = partitionSpecsById(metadata);
  const selectManifest = manifestFilter(specs, pruning, !!capture, counts);
  const v4Planning = snapshot['root-manifest'] && !capture
    ? {
        verifyManifests: options.verifyManifests,
        statsFields: projection.v4StatsFields,
        mayReadLeaf: pruning?.leaf,
        skippedLeaf: counts && ((files?: number) => {
          counts.dataManifests++;
          recordSkippedFiles(counts, files);
        }),
      }
    : undefined;
  let manifests: PlanningManifestRead[];
  let readData:
    (() => AsyncIterable<LoadedPlanningManifest, void, unknown>) | undefined;
  if (v4Planning && !v4Planning.verifyManifests && deferV4Data && !counts) {
    const { readV4SnapshotManifestReads } =
      await import('../../manifests/v4/read-tree.js');
    const reads = await readV4SnapshotManifestReads(
      io, metadata, snapshot, options.encryption,
      v4Planning, options.readLimits,
    );
    ({ manifests, readData } = await deferredV4Reads(
      io, reads, metadata, selectManifest, projection, cache,
    ));
  } else if (
    !snapshot['manifest-list'] &&
    !snapshot['root-manifest'] &&
    snapshot['key-id'] === undefined
  ) {
    manifests = inlineManifestReads(
      metadata, snapshot, selectManifest, projection, capture,
    );
  } else {
    const source = readSignalSource(io);
    const shareLocalList = !capture && isBuiltInLocalRead(source, source.read);
    const prior =
      manifestList ??
      (v4Planning
        ? await readRootManifest(
            io,
            metadata,
            snapshot,
            options.encryption,
            v4Planning,
            options.readLimits,
          )
        : await planningManifestList(
            io,
            metadata,
            snapshot,
            options,
            cache,
            shareLocalList,
          ));
    if (options.verifyManifests && hasAvroRowIdAllocations(snapshot)) {
      await verifyAvroRowIdAllocations(
        io, prior, specs, metadata['next-row-id'], options.readLimits,
      );
    }
    if (capture) {
      capture.prior = prior;
    }
    manifests = listedManifestReads(
      prior, metadata, selectManifest, projection, cache, capture,
      shareLocalList,
    );
  }
  let index: ScanDeleteIndex | undefined;
  if (manifests.some(({ content }) => content === ManifestContent.Deletes)) {
    const { ScanDeleteIndex: DeleteIndex } = await import('./delete-index.js');
    const unpartitioned = new Set(
      [...specs.values()].filter(isUnpartitioned)
        .map(({ 'spec-id': id }) => id),
    );
    index = new DeleteIndex(unpartitioned, schema, sourceTypeChanges);
  }
  return { manifests, pruning, index, readData };
}

export function* liveManifestFiles(
  loaded: LoadedPlanningManifest,
  seen: Set<string>,
  pruning?: ReturnType<typeof manifestFilters>,
  counts?: ManifestPlanCounts,
): Generator<PlannedFile<ContentFile>, void, unknown> {
  const plan = manifestEntryPlanner(
    loaded, seen, toPlannedFile, pruning, counts,
  );
  for (const entry of loaded.entries) {
    const item = plan(entry);
    if (item) {
      yield item;
    }
  }
}

export function manifestEntryPlanner<Item extends PlannedFile<ContentFile>>(
  { manifest, spec, shared, copyFile }: LoadedPlanningManifest,
  seen: Set<string>,
  create: (entry: NormalizedManifestEntry, specId: number) => Item,
  pruning?: ReturnType<typeof manifestFilters>,
  counts?: ManifestPlanCounts,
) {
  const { content, partitionSpecId } = manifest;
  return (
    entry: NormalizedManifestEntry,
  ): Item | undefined => {
    if (entry.status === EntryStatus.Deleted) {
      return;
    }
    if (
      content === ManifestContent.Data &&
      pruning && !pruning.file(entry.file, spec)
    ) {
      if (counts) {
        counts.skippedDataFiles++;
      }
      return;
    }
    const key =
      entry.file.contentOffset == null
        ? entry.file.path
        : `${entry.file.path}\0${entry.file.contentOffset}`;
    const previous = seen.size;
    if (seen.add(key).size === previous) {
      throw new IcebergError(
        'INVALID_METADATA',
        `Duplicate live file ${entry.file.path}`,
      );
    }
    const item = create(entry, partitionSpecId);
    if (content === ManifestContent.Deletes) {
      const reference = referencedPositionDeletePath(item.file);
      if (reference !== undefined) {
        const storedReference = v4VectorDataLocations.get(item.file);
        item.file = {
          ...item.file,
          referencedDataFile: reference,
          columnSizes: null,
          valueCounts: null,
          nullCounts: null,
          nanCounts: null,
          lowerBounds: null,
          upperBounds: null,
        };
        if (storedReference !== undefined) {
          v4VectorDataLocations.set(item.file, storedReference);
        }
      }
    }
    if (copyFile) {
      item.file = copyFile(item.file);
    } else if (shared) {
      item.file = copyManifestDataFile(item.file);
    }
    return item;
  };
}

export function addColocatedDeletion(
  item: PlannedFile, candidates: PlannedFile[],
): void {
  const colocated = colocatedDeletionFile(item.file);
  if (colocated) {
    candidates.push({
      file: colocated,
      specId: item.specId,
      snapshotId: item.snapshotId,
      dataSequenceNumber: item.dataSequenceNumber,
      fileSequenceNumber: item.fileSequenceNumber,
      ...(item.snapshotTimestamp != null && {
        snapshotTimestamp: item.snapshotTimestamp,
      }),
    });
  }
}

export function taskWithDeletes(
  item: PlannedFile,
  index?: ScanDeleteIndex,
): FileScanTask {
  const candidates = index?.forData(item) ?? [];
  addColocatedDeletion(item, candidates);
  if (!candidates.length) {
    return Object.assign(item, { deletes: candidates });
  }
  const vectors = candidates.filter(
    (deletion) => deletion.file.format === 'PUFFIN',
  );
  if (vectors.length > 1) {
    throw new IcebergError(
      'INVALID_METADATA',
      `Multiple deletion vectors for ${item.file.path}`,
    );
  }
  return Object.assign(item, {
    deletes: vectors.length
      ? candidates.filter(
          (deletion) =>
            deletion.file.content === FileContent.EqualityDeletes ||
            deletion.file.format === 'PUFFIN',
        )
      : candidates,
  });
}
