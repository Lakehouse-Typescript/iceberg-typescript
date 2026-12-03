import { requiredValue } from '../required-value.js';
import { ManifestContent } from './wire.js';
import type {
  ManifestFile, ManifestReadDescriptor,
} from './model.js';
import {
  legacyAbsoluteMetadataPath, legacyPathPrefix,
} from '../metadata/location.js';
import { manifestPartitionSpecId } from './avro/read-entries.js';
import { cloneManifestList } from './avro/manifest-list-header.js';
import { avroManifestSpecId, matchManifestPartitionSpec }
  from './avro/partition-layout.js';
import {
  readManifestList,
  validateSnapshotManifestList,
}
  from './avro/manifest-list.js';
import { readManifestBytes } from './read-manifest.js';
import { readManifestBatches, type ManifestRead } from './read-batches.js';
import { decodeInternalAvro, readAvroHeader } from '../avro/container/index.js';
import {
  openRangeFile,
  readWholeFile,
  type FileIO,
} from '../io/files/file-io.js';
import type { FileVersion } from '../io/files/file-version.js';
import type { Snapshot, TableMetadata } from '../metadata/types.js';
import type { EncryptionOptions } from '../encryption/index.js';
import { IcebergError } from '../errors.js';
import type { ReadLimits } from '../io/read/limits.js';
import { bytesPerKibibyte } from '../units/bytes.js';

interface ParsedManifestListCacheEntry {
  readonly manifests: ManifestFile[];
  readonly weight: number;
}

interface ParsedManifestListCache {
  readonly entries: Map<string, ParsedManifestListCacheEntry>;
  bytes: number;
}

type VersionedFileIO = FileIO & {
  getFileVersion(
    location: string,
    signal?: AbortSignal,
  ): Promise<FileVersion | undefined>;
};

const parsedManifestLists = new WeakMap<FileIO, ParsedManifestListCache>();
const parsedManifestListCacheEntries = 128;
const parsedManifestListCacheBytes = 32 * 1024 * 1024;
const parsedManifestListCacheEntryBytes = 4 * 1024 * 1024;

export async function readRootManifest(
  ...args: Parameters<
    typeof import('./v4/read-tree.js').readV4SnapshotManifests
  >
): Promise<ManifestReadDescriptor[]> {
  const { readV4SnapshotManifests } =
    await import('./v4/read-tree.js');
  return readV4SnapshotManifests(...args);
}

export function inlineManifestFile(
  path: string,
  bytes: Uint8Array,
  snapshotId: bigint,
  metadata: TableMetadata | undefined,
  legacyAbsolutePaths: boolean | string = false,
): ManifestFile {
  const prefix = typeof legacyAbsolutePaths === 'string'
    ? legacyAbsolutePaths
    : undefined;
  return {
    path: legacyAbsolutePaths ? legacyAbsoluteMetadataPath(path, prefix) : path,
    length: BigInt(bytes.length),
    partitionSpecId: manifestPartitionSpecId(bytes, path, metadata, true),
    content: ManifestContent.Data,
    sequenceNumber: 0n,
    minSequenceNumber: 0n,
    snapshotId,
    addedFilesCount: null,
    existingFilesCount: null,
    deletedFilesCount: null,
    addedRowsCount: null,
    existingRowsCount: null,
    deletedRowsCount: null,
    partitions: null,
    keyMetadata: null,
    firstRowId: null,
    ...(legacyAbsolutePaths && { legacyAbsolutePaths }),
  };
}

const manifestHeaderBytes = 16 * bytesPerKibibyte;

async function recoverListedSpec(
  io: FileIO,
  manifest: ManifestFile,
  table: TableMetadata,
): Promise<ManifestFile> {
  const { path, length } = manifest;
  const file = length > BigInt(manifestHeaderBytes)
    ? await openRangeFile(io, path, length)
    : undefined;
  const header = file && readAvroHeader(
    await file.read(0, manifestHeaderBytes), true,
  );
  const { metadata } = header ?? decodeInternalAvro(
    await readManifestBytes(io, manifest),
  );
  if (
    (metadata['format-version']?.toString('utf8') ?? '1') !== '1' ||
    avroManifestSpecId(metadata) !== undefined
  ) {
    return manifest;
  }
  const spec = matchManifestPartitionSpec(
    metadata, table, 1, path, undefined, manifest.partitionSpecId,
  );
  const partitionSpecId = spec['spec-id'];
  return partitionSpecId === manifest.partitionSpecId
    ? manifest : { ...manifest, partitionSpecId };
}

export async function recoverListedLegacyManifestSpecs(
  io: FileIO,
  manifests: ManifestFile[],
  table?: TableMetadata,
): Promise<ManifestFile[]> {
  if (!table || (table['partition-specs']?.length ?? 0) < 2) {
    return manifests;
  }
  // Older writers copied inline manifests into lists with spec 0, no partition
  // summaries, and sequence 0. Those lists can outlive their inline history.
  const candidate = (manifest: ManifestFile) =>
    manifest.partitionSpecId === 0 && manifest.sequenceNumber === 0n &&
    manifest.partitions === null && manifest.content === ManifestContent.Data &&
    manifest.keyMetadata === null && !manifest.preview;
  if (!manifests.some(candidate)) {
    return manifests;
  }
  const reads = manifests.map((manifest): ManifestRead<ManifestFile> =>
    candidate(manifest)
      ? { length: manifest.length, read: (scoped) =>
          recoverListedSpec(scoped, manifest, table) }
      : { length: 0n, cached: manifest },
  );
  const recovered: ManifestFile[] = [];
  for await (const manifest of readManifestBatches(io, reads)) {
    recovered.push(manifest);
  }
  return recovered.some((manifest, index) => manifest !== manifests[index])
    ? recovered : manifests;
}

export async function readSnapshotManifestList(
  io: FileIO,
  snapshot: Snapshot,
  metadata?: TableMetadata,
  encryption?: EncryptionOptions,
  readLimits?: ReadLimits,
): Promise<ManifestFile[]> {
  const path = snapshot['manifest-list'];
  const keyId = snapshot['key-id'];
  if (!path) {
    throw new IcebergError(
      'INVALID_ARGUMENT', 'Missing manifest list location',
    );
  }
  const legacy = metadata?.['format-version'] === 4;
  const pathPrefix = legacy && legacyPathPrefix(path);
  const cache = keyId === undefined && readLimits === undefined
    ? parsedManifestListCache(io)
    : undefined;
  const versionBefore = cache
    ? await readFileVersion(io, path)
    : undefined;
  const cacheKey = versionBefore
    ? JSON.stringify([
      path,
      versionBefore.version,
      versionBefore.lastModifiedMs,
      pathPrefix,
    ])
    : undefined;
  const cached = cacheKey
    ? touchParsedManifestList(cache, cacheKey)
    : undefined;
  if (cached) {
    const manifests = cloneManifestList(cached.manifests);
    validateSnapshotManifestList(snapshot, manifests);
    return manifests;
  }
  let bytes: Uint8Array;
  if (keyId !== undefined) {
    if (!metadata) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        'Missing table metadata for encrypted manifest list',
      );
    }
    const { unwrapSnapshotKey, readEncrypted } =
      await import('../encryption/index.js');
    const key = await unwrapSnapshotKey(metadata, keyId, encryption);
    bytes = await readEncrypted(io, path, key);
  } else {
    bytes = await readWholeFile(io, path);
  }
  const manifests = readManifestList(
    bytes, pathPrefix || undefined, readLimits,
  );
  validateSnapshotManifestList(snapshot, manifests);
  if (cache && cacheKey && versionBefore) {
    const versionAfter = await readFileVersion(io, path);
    if (sameFileVersion(versionBefore, versionAfter)) {
      cacheParsedManifestList(cache, cacheKey, manifests, bytes.byteLength);
    }
  }
  return manifests;
}

function parsedManifestListCache(io: FileIO): ParsedManifestListCache {
  let cache = parsedManifestLists.get(io);
  if (!cache) {
    cache = {
      entries: new Map<string, ParsedManifestListCacheEntry>(),
      bytes: 0,
    };
    parsedManifestLists.set(io, cache);
  }
  return cache;
}

async function readFileVersion(
  io: FileIO,
  path: string,
): Promise<FileVersion | undefined> {
  if (!isVersionedFileIO(io)) {
    return;
  }
  try {
    return await io.getFileVersion(path);
  } catch {
    return;
  }
}

function isVersionedFileIO(io: FileIO): io is VersionedFileIO {
  return 'getFileVersion' in io && typeof io.getFileVersion === 'function';
}

function sameFileVersion(
  left: FileVersion,
  right: FileVersion | undefined,
): boolean {
  return right !== undefined && left.version === right.version &&
    left.lastModifiedMs === right.lastModifiedMs;
}

function touchParsedManifestList(
  cache: ParsedManifestListCache | undefined,
  key: string,
): ParsedManifestListCacheEntry | undefined {
  const entry = cache?.entries.get(key);
  if (!cache || !entry) {
    return;
  }
  cache.entries.delete(key);
  cache.entries.set(key, entry);
  return entry;
}

function cacheParsedManifestList(
  cache: ParsedManifestListCache,
  key: string,
  manifests: ManifestFile[],
  sourceBytes: number,
): void {
  const weight = Math.max(128, sourceBytes * 8 + manifests.length * 128);
  if (weight > parsedManifestListCacheEntryBytes) {
    return;
  }
  const previous = cache.entries.get(key);
  if (previous) {
    cache.bytes -= previous.weight;
    cache.entries.delete(key);
  }
  cache.entries.set(key, { manifests: cloneManifestList(manifests), weight });
  cache.bytes += weight;
  while (
    cache.entries.size > parsedManifestListCacheEntries ||
    cache.bytes > parsedManifestListCacheBytes
  ) {
    const key = requiredValue(
      cache.entries.keys().next().value,
      "cacheParsedManifestList cache.entries.keys().next().value value",
    );
    const removed = requiredValue(
      cache.entries.get(key),
      "cacheParsedManifestList lookup result",
    );
    cache.entries.delete(key);
    cache.bytes -= removed.weight;
  }
}

export async function loadSnapshotManifests(
  io: FileIO,
  snapshot: Snapshot,
  metadata?: TableMetadata,
  encryption?: EncryptionOptions,
  readLimits?: ReadLimits,
  referencedFiles?: Set<string>,
): Promise<ManifestReadDescriptor[]> {
  if (snapshot['root-manifest'] !== undefined) {
    if (!metadata) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        'Missing table metadata for v4 root manifest',
      );
    }
    return readRootManifest(
      io,
      metadata,
      snapshot,
      encryption,
      undefined,
      readLimits,
      referencedFiles,
    );
  }
  if (snapshot['manifest-list'] || snapshot['key-id'] !== undefined) {
    const manifests = await readSnapshotManifestList(
      io, snapshot, metadata, encryption, readLimits,
    );
    return recoverListedLegacyManifestSpecs(io, manifests, metadata);
  }
  const legacyAbsolutePaths = metadata?.['format-version'] === 4 &&
    legacyPathPrefix(metadata.location);
  return Promise.all(
    (snapshot.manifests ?? []).map(async (path) =>
      inlineManifestFile(
        path,
        await readWholeFile(io, path),
        snapshot['snapshot-id'],
        metadata,
        legacyAbsolutePaths,
      ),
    ),
  );
}
