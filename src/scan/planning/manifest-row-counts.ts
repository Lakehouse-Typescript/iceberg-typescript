import { ManifestContent } from '../../manifests/wire.js';
import type { ManifestFile } from '../../manifests/index.js';
import type { PartitionSpec, TableMetadata, Snapshot }
  from '../../metadata/index.js';
import type { ScanManifestCache } from '../metadata/manifest-cache.js';
import type { FileIO } from '../../io/files/file-io.js';
import { readSharedManifestList } from '../metadata/manifest-cache.js';
import { readManifestList, validateSnapshotManifestList }
  from '../../manifests/avro/manifest-list.js';

function manifestListRowCount(
  manifests: readonly ManifestFile[],
  specs: readonly PartitionSpec[],
): bigint | undefined {
  const specIds = new Set(specs.map((spec) => spec['spec-id']));
  const seen = new Set<string>();
  let count = 0n;
  for (const manifest of manifests) {
    const {
      addedFilesCount: addedFiles, existingFilesCount: existingFiles,
      addedRowsCount: addedRows, existingRowsCount: existingRows,
    } = manifest;
    if (addedFiles === 0 && existingFiles === 0) {
      continue;
    }
    if (
      manifest.content !== ManifestContent.Data ||
      !specIds.has(manifest.partitionSpecId) ||
      seen.has(manifest.path) ||
      addedRows === null ||
      existingRows === null ||
      addedRows < 0n ||
      existingRows < 0n ||
      (addedFiles === 0 && addedRows !== 0n) ||
      (existingFiles === 0 && existingRows !== 0n)
    ) {
      return;
    }
    seen.add(manifest.path);
    count += addedRows + existingRows;
  }
  return count;
}

const legacyCountSpecs: readonly PartitionSpec[] = [
  { 'spec-id': 0, fields: [] },
];
const checkedManifestListCounts = new WeakMap<
  readonly PartitionSpec[],
  WeakMap<readonly ManifestFile[], bigint | null>
>();

export function rememberManifestListCount(
  metadata: TableMetadata,
  snapshot: Snapshot,
  manifests: readonly ManifestFile[],
  cache: ScanManifestCache | undefined,
): bigint | undefined {
  const specs = metadata['partition-specs'] ?? legacyCountSpecs;
  let checked = cache && checkedManifestListCounts.get(specs);
  if (cache && !checked) {
    checked = new WeakMap();
    checkedManifestListCounts.set(specs, checked);
  }
  let rows = checked?.get(manifests);
  if (rows === undefined) {
    rows = manifestListRowCount(manifests, specs) ?? null;
    checked?.set(manifests, rows);
  }
  if (rows === null) {
    return;
  }
  if (snapshot['snapshot-id'] === metadata['current-snapshot-id']) {
    cache?.rememberCurrentRowCount(snapshot, rows);
  }
  return rows;
}

export function countLocalManifestList(
  io: FileIO,
  metadata: TableMetadata,
  snapshot: Snapshot,
  path: string,
  cache: ScanManifestCache,
): bigint | undefined | Promise<bigint | undefined> {
  const manifests = cache.list(snapshot);
  if (manifests) {
    return rememberManifestListCount(metadata, snapshot, manifests, cache);
  }
  return readSharedManifestList(io, path, readManifestList, (entry) => {
    validateSnapshotManifestList(snapshot, entry.value);
    cache.rememberSharedList(snapshot, entry);
    return rememberManifestListCount(metadata, snapshot, entry.value, cache);
  });
}
