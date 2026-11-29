import { readSignalSource } from '../../io/file-io.js';
import type { FileIO } from '../../io/file-io.js';
import { allowsHttpManifestListCache } from '../../io/http/file-io.js';
import type { Snapshot, TableMetadata } from '../../metadata/index.js';

interface RemoteManifestListCache {
  io: FileIO;
  entry?: { snapshot: Snapshot; bytes: Uint8Array };
}

// Each open metadata view retains at most one immutable manifest list.
const remoteLists = new WeakMap<TableMetadata, RemoteManifestListCache>();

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
