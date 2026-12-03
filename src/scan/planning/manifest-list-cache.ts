import {
  combineReadSignals,
  readSignalSource,
} from '../../io/files/file-io.js';
import type { FileIO } from '../../io/files/file-io.js';
import { allowsHttpManifestListCache } from '../../io/http/file-io.js';
import type { Snapshot, TableMetadata } from '../../metadata/index.js';
import { selectSnapshot } from '../../metadata/index.js';
import { checkBatchSize, scanLimit } from './options.js';
import type { ColumnScanOptions } from './options.js';

interface RemoteManifestListCache {
  io: FileIO;
  entry?: { snapshot: Snapshot; bytes: Uint8Array };
}

// Each open metadata view retains at most one immutable manifest list.
const remoteLists = new WeakMap<TableMetadata, RemoteManifestListCache>();
const openingLists = new WeakSet<FileIO>();

export function openingRemoteManifestList(io: FileIO): boolean {
  return openingLists.has(readSignalSource(io));
}

export function openRemoteManifestList(
  io: FileIO, metadata: TableMetadata,
  options: ColumnScanOptions<object> = {},
): { io: FileIO; controller: AbortController } | undefined {
  if (metadata['format-version'] !== 3 || !allowsHttpManifestListCache(io) ||
      options.filter || options.lineage ||
      options.readObserver || options.metricsReporter || options.readLimits ||
      options.encryption || options.verifyManifests) {
    return;
  }
  if (options.batchSize !== undefined) {
    checkBatchSize(options.batchSize);
  }
  if (scanLimit(options.limit) === 0) {
    return;
  }
  const snapshot = selectSnapshot(metadata, options);
  const path = snapshot?.['manifest-list'];
  if (!path || snapshot['key-id'] !== undefined) {
    return;
  }
  const controller = new AbortController();
  const signal = combineReadSignals(options.signal, controller.signal);
  const bytes = io.read(path, signal);
  void bytes.catch(() => {});
  const scoped: FileIO = {
    ...io,
    read(location, signal) {
      return location === path ? bytes : io.read(location, signal);
    },
  };
  openingLists.add(scoped);
  return { io: scoped, controller };
}

export function registerRemoteManifestListCache(
  io: FileIO, metadata: TableMetadata,
): void {
  const source = readSignalSource(io);
  if (metadata['format-version'] === 2 && allowsHttpManifestListCache(source)) {
    remoteLists.set(metadata, { io: source });
  }
}

export function remoteManifestListCache(io: FileIO, metadata: TableMetadata) {
  const cache = remoteLists.get(metadata);
  const source = readSignalSource(io);
  return cache?.io === source && allowsHttpManifestListCache(source)
    ? cache : undefined;
}
