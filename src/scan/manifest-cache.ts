import { IcebergError } from '../errors.js';
import type { FileIO } from '../io/file-io.js';
import {
  consumeLocalMetadata,
  isBuiltInLocalRead,
} from '../io/local/file-io.js';
import type { SmallLocalFile } from '../io/local/file-io.js';
import { LocalReadCache } from '../io/local/read-cache.js';
import type {
  NormalizedManifestEntry,
  ManifestFile,
  ContentFileDescriptor,
  ContentFile,
} from '../manifests/index.js';
import type {
  PartitionSpec,
  Schema,
  Snapshot,
  TableMetadata,
} from '../metadata/index.js';
import type { FileScanTask } from './planning.js';
import {
  bytesPerKibibyte,
  bytesPerKibibyteBigInt,
  bytesPerMebibyte,
} from '../units/bytes.js';

const budget = 16 * bytesPerMebibyte;
const maxObjects = 256;

type ManifestListEntry = { kind: 'list'; value: ManifestFile[]; size: number };
type CacheKey = Snapshot | ManifestFile | symbol;
type CacheEntry =
  | ManifestListEntry
  | {
      kind: 'manifest'; value: readonly NormalizedManifestEntry[]; size: number;
    }
  | { kind: 'read-plan'; schema: Schema; value: FileScanTask[]; size: number }
  | EmptyStatsManifest;

interface EmptyStatsManifest {
  kind: 'empty-stats-manifest';
  bytes: Buffer;
  entries: readonly NormalizedManifestEntry[];
  copyFile(file: ContentFile): ContentFile;
  size: number;
}

function bytesSize(
  values: ReadonlyMap<number, Uint8Array> | null | undefined,
): number {
  let size = 0;
  for (const value of values?.values() ?? []) {
    size += 96 + value.byteLength;
  }
  return size;
}

function cachedFileSize(
  file: ContentFileDescriptor, emptyStats = false,
): number {
  let size =
    640 +
    file.path.length * 2 +
    (file.referencedDataFile?.length ?? 0) * 2 +
    (file.keyMetadata?.byteLength ?? 0) +
    24 * ((file.splitOffsets?.length ?? 0) + (file.equalityIds?.length ?? 0));
  if (!emptyStats) {
    size += 80 * (
      (file.columnSizes?.size ?? 0) + (file.valueCounts?.size ?? 0) +
      (file.nullCounts?.size ?? 0) + (file.nanCounts?.size ?? 0)
    ) + bytesSize(file.lowerBounds) + bytesSize(file.upperBounds);
  }
  for (const partition of Object.values(file.partition)) {
    size +=
      64 +
      (() => {
        if (partition instanceof Uint8Array) {
          return partition.byteLength;
        }
        if (typeof partition === 'string') {
          return partition.length * 2;
        }
        return 0;
      })();
  }
  return size;
}

function manifestListSize(
  manifests: readonly ManifestFile[],
  encodedBytes: number,
): number {
  let size = encodedBytes + 256;
  for (const manifest of manifests) {
    size +=
      384 + manifest.path.length * 2 + (manifest.keyMetadata?.byteLength ?? 0);
    for (const field of manifest.partitions ?? []) {
      size +=
        96 +
        (field.lowerBound?.byteLength ?? 0) +
        (field.upperBound?.byteLength ?? 0);
    }
  }
  return size;
}

function capturedFileOverhead(capture: SmallLocalFile | undefined): number {
  return capture
    ? 192 + (capture.path.length + capture.fingerprint.length) * 2
    : 0;
}

const decodedManifestLists = new LocalReadCache<{
  bytes: Buffer;
  entry: ManifestListEntry;
  capture: SmallLocalFile | undefined;
}>(
  bytesPerMebibyte,
  ({ entry, capture }) => entry.size + capturedFileOverhead(capture),
);

export function readSharedManifestList<Result>(
  io: FileIO,
  path: string,
  decode: (bytes: Uint8Array) => ManifestFile[],
  use: (entry: ManifestListEntry) => Result,
): Promise<Result> {
  const saved = decodedManifestLists.get(path);
  function find(bytes: Uint8Array, capture?: SmallLocalFile): Result {
    if (saved && (saved.bytes === bytes || saved.bytes.equals(bytes))) {
      if (capture && capture !== saved.capture) {
        decodedManifestLists.set(path, {
          bytes: capture.bytes,
          entry: saved.entry,
          capture,
        });
      }
      return use(saved.entry);
    }
    const value = decode(bytes);
    const entry: ManifestListEntry = {
      kind: 'list',
      value,
      size: manifestListSize(value, bytes.byteLength),
    };
    if (bytes.byteLength <= 128 * bytesPerKibibyte) {
      decodedManifestLists.set(path, {
        bytes: capture?.bytes ?? Buffer.from(bytes),
        entry,
        capture,
      });
    }
    return use(entry);
  }
  const read = () =>
    Promise.resolve(io.read(path)).then((bytes) => find(bytes));
  const receive = (capture?: SmallLocalFile) =>
    capture ? find(capture.bytes, capture) : read();
  if (isBuiltInLocalRead(io, io.read)) {
    return (
      consumeLocalMetadata(path, saved?.capture, !!saved, receive) ?? read()
    );
  }
  return read();
}

interface DecodedManifest {
  bytes: Buffer;
  entries: readonly NormalizedManifestEntry[];
}

const decodedManifests = new LocalReadCache<DecodedManifest>(
  8 * bytesPerMebibyte,
  ({ bytes, entries }) =>
    bytes.byteLength +
    entries.reduce((size, entry) => size + cachedFileSize(entry.file), 0),
);

function decodedManifestKey(
  manifest: ManifestFile,
  spec: PartitionSpec,
  omitMetrics: boolean,
): string {
  // Manifest-list values can affect inherited entry fields.
  return JSON.stringify([
    manifest.path,
    manifest.content,
    manifest.partitionSpecId,
    manifest.snapshotId.toString(),
    manifest.sequenceNumber.toString(),
    manifest.firstRowId?.toString(),
    manifest.legacyAbsolutePaths,
    spec.fields.map((field) => [field['field-id'], field.name]),
    omitMetrics,
  ]);
}

function rememberDecodedManifest(
  key: string,
  bytes: Uint8Array,
  cached: DecodedManifest | undefined,
  decode: () => Iterable<NormalizedManifestEntry, void, unknown>,
): readonly NormalizedManifestEntry[] {
  if (cached && (cached.bytes === bytes || cached.bytes.equals(bytes))) {
    return cached.entries;
  }
  const entries = [...decode()];
  decodedManifests.set(key, { bytes: Buffer.from(bytes), entries });
  return entries;
}

export function shareDecodedManifest(
  manifest: ManifestFile,
  spec: PartitionSpec,
  bytes: Uint8Array,
  omitMetrics: boolean,
  decode: () => Iterable<NormalizedManifestEntry, void, unknown>,
): readonly NormalizedManifestEntry[] {
  if (bytes.byteLength > 128 * bytesPerKibibyte) {
    return [...decode()];
  }
  const key = decodedManifestKey(manifest, spec, omitMetrics);
  return rememberDecodedManifest(key, bytes, decodedManifests.get(key), decode);
}

/**
 * A one-off read owns its decoded entries. Repeated reads can share entries
 * across local handles after revalidating the file bytes.
 */
export async function readSharedManifest(
  manifest: ManifestFile,
  spec: PartitionSpec,
  omitMetrics: boolean,
  read: () => Promise<Uint8Array>,
  decode: (bytes: Uint8Array) =>
    Iterable<NormalizedManifestEntry, void, unknown>,
): Promise<{
  entries: readonly NormalizedManifestEntry[];
  length: number;
  shared: boolean;
}> {
  const { length } = manifest;
  if (length <= 0n || length > 128n * bytesPerKibibyteBigInt) {
    const bytes = await read();
    return {
      entries: [...decode(bytes)], length: bytes.byteLength, shared: false,
    };
  }
  const key = decodedManifestKey(manifest, spec, omitMetrics);
  const cached = decodedManifests.get(key);
  const bytes = await read();
  const shared = cached !== undefined || decodedManifests.repeatedKey(key);
  const entries = shared
    ? rememberDecodedManifest(key, bytes, cached, () => decode(bytes))
    : [...decode(bytes)];
  return { entries, length: bytes.byteLength, shared };
}

export class ScanManifestCache {
  private objects?: Map<CacheKey, CacheEntry>;
  private first: { key: CacheKey; entry: CacheEntry } | undefined;
  private projected?: WeakMap<ManifestFile, symbol>;
  private emptyStats?: WeakMap<ManifestFile, symbol>;
  private plans?: WeakMap<Snapshot, symbol>;
  private filteredPlans?: WeakMap<Snapshot, { filter: string; key: symbol }>;
  private readManifests?: WeakSet<ManifestFile>;
  private currentCount:
    { snapshot: Snapshot; result: Promise<bigint> } | undefined;
  private size = 0;

  private delete(key: CacheKey): void {
    const previous = this.objects?.get(key);
    if (previous) {
      this.size -= previous.size;
      this.objects?.delete(key);
    } else if (this.first?.key === key) {
      this.size = 0;
      this.first = undefined;
    }
  }

  private get(key: CacheKey): CacheEntry | undefined {
    const objects = this.objects;
    if (!objects) {
      return this.first?.key === key ? this.first.entry : undefined;
    }
    const entry = objects.get(key);
    if (entry) {
      objects.delete(key);
      objects.set(key, entry);
    }
    return entry;
  }

  private set(key: CacheKey, entry: CacheEntry): void {
    if (entry.size > budget) {
      return;
    }
    let objects = this.objects;
    if (!objects) {
      const first = this.first;
      // A count often needs only one list. Allocate the map when a second entry
      // arrives.
      if (!first) {
        this.first = { key, entry };
        this.size = entry.size;
        return;
      }
      if (first.key === key) {
        return;
      }
      this.objects = objects = new Map([[first.key, first.entry]]);
      this.first = undefined;
    }
    if (objects.has(key)) {
      return;
    }
    while (this.size + entry.size > budget || objects.size === maxObjects) {
      const oldest = objects.entries().next();
      if (oldest.done) {
        throw new IcebergError(
          'INTERNAL_ERROR',
          'Inconsistent scan manifest cache size',
        );
      }
      const [evictedKey, evicted] = oldest.value;
      if (evictedKey === this.currentCount?.snapshot) {
        this.currentCount = undefined;
      }
      this.size -= evicted.size;
      objects.delete(evictedKey);
    }
    objects.set(key, entry);
    this.size += entry.size;
  }

  list(snapshot: Snapshot): ManifestFile[] | undefined {
    const entry = this.get(snapshot);
    return entry?.kind === 'list' ? entry.value : undefined;
  }

  rememberList(
    snapshot: Snapshot,
    value: ManifestFile[],
    encodedBytes: number,
  ): void {
    this.set(snapshot, {
      kind: 'list',
      value,
      size: manifestListSize(value, encodedBytes),
    });
  }

  rememberSharedList(snapshot: Snapshot, entry: ManifestListEntry): void {
    this.set(snapshot, entry);
  }

  currentRowCount(): Promise<bigint> | undefined {
    return this.currentCount?.result;
  }

  rememberCurrentRowCount(snapshot: Snapshot, rows: bigint): void {
    const entry =
      this.objects?.get(snapshot) ??
      (this.first?.key === snapshot ? this.first.entry : undefined);
    if (entry?.kind === 'list' && this.currentCount?.snapshot !== snapshot) {
      this.currentCount = { snapshot, result: Promise.resolve(rows) };
    }
  }

  readPlan(
    snapshot: Snapshot,
    schema: Schema,
    filter?: string,
  ): FileScanTask[] | undefined {
    const filtered =
      filter === undefined ? undefined : this.filteredPlans?.get(snapshot);
    let key: symbol | undefined;
    if (filter === undefined) {
      key = this.plans?.get(snapshot);
    } else if (filtered?.filter === filter) {
      key = filtered.key;
    } else {
      key = undefined;
    }
    const entry = key === undefined ? undefined : this.get(key);
    return entry?.kind === 'read-plan' && entry.schema === schema
      ? entry.value
      : undefined;
  }

  rememberReadPlan(
    snapshot: Snapshot,
    schema: Schema,
    value: FileScanTask[],
    filter?: string,
  ): void {
    if (value.length > 512) {
      return;
    }
    let size = 256;
    for (const task of value) {
      size += 160 + cachedFileSize(task.file);
      for (const { file } of task.deletes) {
        if (file.format !== 'PUFFIN') {
          return;
        }
        size += 160 + cachedFileSize(file);
      }
      if (size > 256 * bytesPerKibibyte) {
        return;
      }
    }
    let key: symbol;
    if (filter === undefined) {
      const plans = (this.plans ??= new WeakMap());
      key = plans.get(snapshot) ?? Symbol();
      plans.set(snapshot, key);
    } else {
      const plans = (this.filteredPlans ??= new WeakMap());
      key = plans.get(snapshot)?.key ?? Symbol();
      this.delete(key);
      plans.set(snapshot, { filter, key });
    }
    this.set(key, { kind: 'read-plan', schema, value, size });
  }

  manifest(
    manifest: ManifestFile,
    omitMetrics = false,
  ): readonly NormalizedManifestEntry[] | undefined {
    const projection = omitMetrics ? this.projected?.get(manifest) : undefined;
    const entry =
      this.get(manifest) ??
      (projection === undefined ? undefined : this.get(projection));
    return entry?.kind === 'manifest' ? entry.value : undefined;
  }

  shouldRememberManifest(manifest: ManifestFile): boolean {
    // Avoid retaining and copying decoded entries for one-off scans.
    const seen = (this.readManifests ??= new WeakSet());
    if (seen.has(manifest)) {
      return true;
    }
    seen.add(manifest);
    return false;
  }

  rememberManifest(
    manifest: ManifestFile,
    value: readonly NormalizedManifestEntry[],
    encodedBytes: number,
    omitMetrics = false,
  ): void {
    let size = encodedBytes + 256;
    for (const { file } of value) {
      size += cachedFileSize(file);
    }
    let key: ManifestFile | symbol = manifest;
    if (omitMetrics) {
      const projected = (this.projected ??= new WeakMap());
      key = projected.get(manifest) ?? Symbol();
      projected.set(manifest, key);
    }
    this.set(key, { kind: 'manifest', value, size });
  }

  emptyStatsManifest(manifest: ManifestFile): EmptyStatsManifest | undefined {
    const key = this.emptyStats?.get(manifest);
    const entry = key === undefined ? undefined : this.get(key);
    return entry?.kind === 'empty-stats-manifest' ? entry : undefined;
  }

  rememberEmptyStatsManifest(
    manifest: ManifestFile,
    bytes: Uint8Array,
    entries: readonly NormalizedManifestEntry[],
    copyFile: EmptyStatsManifest['copyFile'],
  ): EmptyStatsManifest {
    const keys = (this.emptyStats ??= new WeakMap());
    const key = keys.get(manifest) ?? Symbol();
    this.delete(key);
    let size = bytes.byteLength + 256;
    for (const { file } of entries) {
      size += 64 + cachedFileSize(file, true);
    }
    const cached: EmptyStatsManifest = {
      kind: 'empty-stats-manifest',
      bytes: Buffer.from(bytes),
      entries,
      copyFile,
      size,
    };
    keys.set(manifest, key);
    this.set(key, cached);
    return cached;
  }
}

// A registered local handle can create its cache when it first plans, counts,
// or commits a snapshot.
const localScanManifestCaches = new WeakMap<
  TableMetadata,
  ScanManifestCache | null
>();

export function registerLocalScanManifestCache(metadata: TableMetadata): void {
  localScanManifestCaches.set(metadata, null);
}

export function scanManifestCacheFor(
  metadata: TableMetadata,
): ScanManifestCache | undefined {
  const saved = localScanManifestCaches.get(metadata);
  if (saved !== null) {
    return saved;
  }
  const cache = new ScanManifestCache();
  localScanManifestCaches.set(metadata, cache);
  return cache;
}
