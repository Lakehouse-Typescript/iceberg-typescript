import { mayHaveAddedOrExistingFiles } from '../../manifests/model.js';
import { FileContent, ManifestContent } from '../../manifests/wire.js';
import type { FileIO } from '../../io/files/file-io.js';
import type { ManifestRead } from '../../manifests/read-batches.js';
import {
  decodeAvroManifest,
  readManifest,
  readManifestWithSelectedMetrics,
  readManifestWithoutMetrics,
} from '../../manifests/avro/read-entries.js';
import { loadManifest, readManifestBytes }
  from '../../manifests/read-manifest.js';
import type {
  ContentFileDescriptor,
  ContentFile,
  LoadedManifest,
  NormalizedManifestEntry,
  ManifestReadDescriptor,
} from '../../manifests/index.js';
import type {
  PartitionSpec,
  Schema,
  Snapshot,
  TableMetadata,
} from '../../metadata/index.js';
import { readSharedManifest } from '../metadata/manifest-cache.js';
import {
  copyAvroDataFileWithoutMetrics, copyManifestDataFile,
} from '../metadata/manifest-file-copy.js';
import type { ScanManifestCache } from '../metadata/manifest-cache.js';
import type { dataPruning } from './manifest-pruning.js';
import { selectedStats } from '../output/plan.js';
import type { PlanOptions } from './plan-types.js';
import type { ReadLimits } from '../../io/read/limits.js';
import { inlineManifestFile } from '../../manifests/snapshot-manifests.js';
import {
  assignEmptyMetricMaps, compactMetricMask,
} from '../../manifests/avro/file-metrics.js';
import { bytesPerKibibyteBigInt } from '../../units/bytes.js';

export interface LoadedPlanningManifest {
  manifest: ManifestReadDescriptor;
  spec: PartitionSpec;
  entries: Iterable<NormalizedManifestEntry, unknown, unknown>;
  shared?: true;
  copyFile?(file: ContentFile): ContentFile;
  statsReady?: true;
  forWrite?: LoadedManifest;
}

export type PlanningManifestRead = ManifestRead<LoadedPlanningManifest> & {
  content: ManifestReadDescriptor['content'];
};

export interface ManifestCapture {
  removedPaths: ReadonlySet<string> | undefined;
  removesDataFile?: (
    file: ContentFileDescriptor,
    spec: PartitionSpec,
  ) => boolean;
  prior: ManifestReadDescriptor[];
  loaded: Map<string, LoadedManifest>;
}

function capturedManifest(
  bytes: Uint8Array,
  manifest: ManifestReadDescriptor,
  spec: PartitionSpec,
  table: TableMetadata,
  readLimits: ReadLimits | undefined,
): LoadedPlanningManifest {
  const forWrite = decodeAvroManifest(
    bytes, manifest, spec, table, false, readLimits,
  );
  return { manifest, spec, entries: forWrite.entries, forWrite };
}

export function projectManifestMetrics(
  metadata: TableMetadata,
  schema: Schema,
  options: PlanOptions,
  pruning: ReturnType<typeof dataPruning> | undefined,
  capture: ManifestCapture | undefined,
  scanProjection: boolean,
  onSkipped?: () => void,
) {
  const { readLimits } = options;
  const omitDataMetrics = scanProjection && !pruning;
  const metrics =
    !capture && options.statsFields !== undefined
      ? selectedStats(
          schema,
          options.statsFields,
          options.caseSensitive ?? true,
        )
      : undefined;
  const neededMetrics =
    (metrics || (scanProjection && pruning)) &&
    new Set([
      ...(metrics ?? []),
      ...(pruning?.fieldIds ?? []),
      ...(pruning
        ? (metadata['stats-fields']?.map((field) => field['field-id']) ?? [])
        : []),
    ]);
  const projectedRead = neededMetrics
      ? (
          bytes: Uint8Array,
          manifest: ManifestReadDescriptor,
          spec: PartitionSpec,
          limits = readLimits,
          compactEmptyStats?: true,
        ) =>
          readManifestWithSelectedMetrics(
            bytes, manifest, spec, neededMetrics, limits,
            pruning?.fileRange, onSkipped, compactEmptyStats,
          )
      : undefined;
  const statsReady: { statsReady: true } | undefined =
    metrics && neededMetrics && neededMetrics.size === metrics.size
      ? { statsReady: true }
      : undefined;
  return {
    omitDataMetrics,
    emptyStats: neededMetrics !== false && neededMetrics?.size === 0,
    projectedRead,
    statsReady,
    readLimits,
    v4StatsFields:
      neededMetrics || (omitDataMetrics ? new Set<number>() : undefined),
  };
}

type MetricProjection = ReturnType<typeof projectManifestMetrics>;
type ManifestSelector = (
  manifest: ManifestReadDescriptor,
) => PartitionSpec | undefined;
type ManifestDecoder = (
  bytes: Uint8Array,
  manifest: ManifestReadDescriptor,
  spec: PartitionSpec,
  readLimits?: ReadLimits,
  compactEmptyStats?: true,
) => ReturnType<typeof readManifest>;

interface ManifestDecoding {
  read: ManifestDecoder;
  omitMetrics: boolean;
  projectMetrics: boolean;
  emptyStats: boolean;
  statsReady: MetricProjection['statsReady'];
  readLimits: ReadLimits | undefined;
}

function manifestDecoding(
  {
    omitDataMetrics, projectedRead, statsReady, readLimits, emptyStats,
  }: MetricProjection,
  manifests: readonly ManifestReadDescriptor[],
): ManifestDecoding {
  // Equality deletes can need data-file metrics for pruning.
  const hasDeletes =
    (omitDataMetrics || projectedRead) &&
    manifests.some(
      (manifest) =>
        manifest.content === ManifestContent.Deletes &&
        mayHaveAddedOrExistingFiles(manifest),
    );
  const omitMetrics = omitDataMetrics && !hasDeletes;
  const projected = hasDeletes ? undefined : projectedRead;
  return {
    read:
      projected ?? (omitMetrics ? readManifestWithoutMetrics : readManifest),
    readLimits,
    omitMetrics,
    projectMetrics: projected !== undefined,
    emptyStats: emptyStats && projected !== undefined,
    statsReady: projected ? statsReady : undefined,
  };
}

export function inlineManifestReads(
  metadata: TableMetadata,
  snapshot: Snapshot,
  selectManifest: ManifestSelector,
  projection: MetricProjection,
  capture: ManifestCapture | undefined,
): PlanningManifestRead[] {
  const decode = manifestDecoding(projection, []);
  const manifests: PlanningManifestRead[] = [];
  for (const path of snapshot.manifests ?? []) {
    manifests.push({
      content: ManifestContent.Data,
      length: 0n,
      async read(scoped) {
        const bytes = await scoped.read(path);
        const manifest = inlineManifestFile(
          path,
          bytes,
          snapshot['snapshot-id'],
          metadata,
          metadata['format-version'] === 4,
        );
        const spec = selectManifest(manifest);
        if (spec) {
          return decodeManifest(
            bytes, manifest, spec, metadata, decode, capture,
          );
        }
      },
    });
  }
  return manifests;
}

function decodeManifest(
  bytes: Uint8Array,
  manifest: ManifestReadDescriptor,
  spec: PartitionSpec,
  metadata: TableMetadata,
  decode: ManifestDecoding,
  capture: ManifestCapture | undefined,
): LoadedPlanningManifest {
  return capture
    ? capturedManifest(bytes, manifest, spec, metadata, decode.readLimits)
    : {
        manifest,
        spec,
        entries: decode.read(bytes, manifest, spec, decode.readLimits),
        ...decode.statsReady,
      };
}

export function listedManifestReads(
  prior: readonly ManifestReadDescriptor[],
  metadata: TableMetadata,
  selectManifest: ManifestSelector,
  projection: MetricProjection,
  cache: ScanManifestCache | undefined,
  capture: ManifestCapture | undefined,
  local: boolean,
): PlanningManifestRead[] {
  const decode = manifestDecoding(projection, prior);
  const memo = cache && cachePlanningEntries(prior) ? cache : undefined;
  const projected = local && decode.emptyStats && cache &&
    cachePlanningEntries(prior, 12_288) ? cache : undefined;
  const manifests: PlanningManifestRead[] = [];
  for (const manifest of prior) {
    const spec = selectManifest(manifest);
    if (spec) {
      manifests.push(
        listedManifestRead(
          manifest, spec, metadata, decode, memo, capture, projected,
        ),
      );
    }
  }
  return manifests;
}

function cachePlanningEntries(
  manifests: readonly ManifestReadDescriptor[],
  limit = 4096,
): boolean {
  // Cache plans only when the live entry count has a known upper bound.
  let entries = 0;
  for (const { addedFilesCount, existingFilesCount } of manifests) {
    if (addedFilesCount === null || existingFilesCount === null) {
      return false;
    }
    entries += addedFilesCount + existingFilesCount;
    if (entries > limit) {
      return false;
    }
  }
  return true;
}

function listedManifestRead(
  manifest: ManifestReadDescriptor,
  spec: PartitionSpec,
  metadata: TableMetadata,
  decode: ManifestDecoding,
  cache: ScanManifestCache | undefined,
  capture: ManifestCapture | undefined,
  projected: ScanManifestCache | undefined,
): PlanningManifestRead {
  const { content, length } = manifest;
  if (manifest.decoded) {
    const { entries } = manifest.decoded;
    return {
      content,
      length,
      cached: {
        manifest,
        spec,
        entries,
        ...(capture && { forWrite: manifest.decoded }),
      },
    };
  }
  const { omitMetrics, projectMetrics } = decode;
  const memo =
    manifest.keyMetadata == null && !projectMetrics ? cache : undefined;
  const cached = memo?.manifest(manifest, omitMetrics);
  if (cached) {
    return {
      content,
      length,
      cached: { manifest, spec, entries: cached, shared: true },
    };
  }
  return {
    content,
    length,
    async read(scoped) {
      if (manifest.preview) {
        const loaded = await loadManifest(
          scoped, manifest, spec, metadata, false, decode.readLimits,
        );
        return {
          manifest,
          spec,
          entries: loaded.entries,
          ...(capture && { forWrite: loaded }),
        };
      }
      if (
        projected && content === ManifestContent.Data &&
        manifest.keyMetadata == null &&
        length > 0n && length <= 128n * bytesPerKibibyteBigInt
      ) {
        return readEmptyStatsManifest(
          scoped, manifest, spec, decode, projected,
        );
      }
      if (!memo || capture) {
        const bytes = await readManifestBytes(scoped, manifest);
        return decodeManifest(bytes, manifest, spec, metadata, decode, capture);
      }
      return readCachedManifest(scoped, manifest, spec, decode, memo);
    },
  };
}

function copyEmptyStatsEntries(entries: readonly NormalizedManifestEntry[]) {
  // Most files in one manifest have the same metrics present.
  const first = entries[0]?.file;
  const common = first ? compactMetricMask(first) : 0;
  let exceptions: WeakMap<ContentFile, number> | undefined;
  for (const { file } of entries) {
    const mask = compactMetricMask(file);
    if (mask !== common) {
      (exceptions ??= new WeakMap()).set(file, mask);
    }
  }
  return (file: ContentFile): ContentFile => {
    if (file.content !== FileContent.Data) {
      return copyManifestDataFile(file);
    }
    const copy = copyAvroDataFileWithoutMetrics(file);
    assignEmptyMetricMaps(copy, exceptions?.get(file) ?? common);
    return copy;
  };
}

async function readEmptyStatsManifest(
  io: FileIO,
  manifest: ManifestReadDescriptor,
  spec: PartitionSpec,
  decode: ManifestDecoding,
  cache: ScanManifestCache,
): Promise<LoadedPlanningManifest> {
  const bytes = await readManifestBytes(io, manifest);
  const cached = cache.emptyStatsManifest(manifest);
  if (cached?.bytes.equals(bytes)) {
    return {
      manifest, spec, entries: cached.entries, copyFile: cached.copyFile,
      ...decode.statsReady,
    };
  }
  if (!cache.shouldRememberManifest(manifest)) {
    const entries = decode.read(bytes, manifest, spec, decode.readLimits);
    return { manifest, spec, entries, ...decode.statsReady };
  }
  const decoded = [
    ...decode.read(bytes, manifest, spec, decode.readLimits, true),
  ];
  const { copyFile } = cache.rememberEmptyStatsManifest(
    manifest, bytes, decoded, copyEmptyStatsEntries(decoded),
  );
  return { manifest, spec, entries: decoded, copyFile, ...decode.statsReady };
}

async function readCachedManifest(
  io: FileIO,
  manifest: ManifestReadDescriptor,
  spec: PartitionSpec,
  decode: ManifestDecoding,
  cache: ScanManifestCache,
): Promise<LoadedPlanningManifest> {
  const { omitMetrics } = decode;
  const { entries, length, shared } = await readSharedManifest(
    manifest,
    spec,
    omitMetrics,
    () => readManifestBytes(io, manifest),
    (bytes) => decode.read(bytes, manifest, spec, decode.readLimits),
  );
  const remember = cache.shouldRememberManifest(manifest);
  if (remember) {
    cache.rememberManifest(manifest, entries, length, omitMetrics);
  }
  return {
    manifest, spec, entries, ...((shared || remember) && { shared: true }),
  };
}
