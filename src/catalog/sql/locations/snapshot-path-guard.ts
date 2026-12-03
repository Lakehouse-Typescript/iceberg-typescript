import { catalogError } from '../../errors.js';
import type { FileIO } from '../../../io/files/file-io.js';
import { localFileIO } from '../../../io/local/file-io.js';
import { readTableMetadata } from '../../../table/local/metadata-cache.js';
import { resolveMetadataPath } from '../../../metadata/location.js';
import type { TableMetadata } from '../../../metadata/index.js';
import type { EncryptionOptions } from '../../../encryption/index.js';
import {
  isStatisticsPath,
  tableStatisticsEntries,
} from '../../../metadata/metrics/statistics.js';
import {
  assertLocationWithinRoot,
  isLocationWithinRoot,
  isRemoteMetastorePath,
  locationIdentity,
  locationsOverlap,
  metastoreMetadataRoot,
} from './location.js';
import { withReadPathValidation } from '../../../io/files/validated-file-io.js';
import {
  createStorageLocationPathCache,
  type StorageLocationPathCache,
} from '../../../io/locations/storage-location.js';

export async function allowedTableSnapshotFiles(
  io: FileIO,
  warehouse: string,
  metadata: TableMetadata,
  reservedLocations: readonly string[],
  options: {
    encryption?: EncryptionOptions;
    allowEncryptedSnapshots?: boolean;
    pathCache?: StorageLocationPathCache;
    assertNoReservedLocationOverlap?: (
      locations: readonly string[],
      pathCache: StorageLocationPathCache,
      tableLocationProbe?: boolean,
    ) => Promise<void>;
  } = {},
): Promise<ReadonlySet<string>> {
  const pathCache = options.pathCache ?? createStorageLocationPathCache();
  const collect = async (
    state: TableMetadata,
    history: Set<string>,
  ): Promise<ReadonlySet<string>> => {
    const allowed = new Set<string>();
    for (const entry of hasSnapshotPathsOutsideLocation(state, pathCache)
      ? state['metadata-log'] ?? []
      : []) {
      const previousLocation = resolveMetadataPath(
        state.location,
        entry['metadata-file'],
      );
      const identity = locationIdentity(previousLocation, pathCache);
      if (history.has(identity)) {
        continue;
      }
      history.add(identity);
      assertLocationWithinRoot(
        warehouse, previousLocation, 'INVALID_METADATA', pathCache,
      );
      if (options.assertNoReservedLocationOverlap) {
        await options.assertNoReservedLocationOverlap(
          [previousLocation], pathCache, false,
        );
      } else {
        assertNoReservedPathOverlap(
          new Set([previousLocation]), reservedLocations, pathCache,
        );
      }
      const previous = await readTableMetadata(io, previousLocation);
      for (const file of await collect(previous, history)) {
        allowed.add(file);
      }
    }

    assertLocationWithinRoot(
      warehouse, state.location, 'INVALID_METADATA', pathCache,
    );
    const filtered = metadataWithAllowedSnapshots(state, options);
    const metadataRoot = metastoreMetadataRoot(
      state,
      isRemoteMetastorePath(state.location) || io !== localFileIO,
    );
    const { retainedSnapshotFiles } =
      await import('../../../maintenance/expiration/files.js');
    const files = await retainedSnapshotFiles(
      withReadPathValidation(io, (path: string) => {
        assertSnapshotOwnedLocation(
          warehouse,
          state.location,
          path,
          metadataRoot,
          allowed,
          pathCache,
        );
      }),
      filtered,
      true,
      options.encryption,
    );
    const metadataHistory = new Set(
      (state['metadata-log'] ?? []).map((entry) =>
        locationIdentity(
          resolveMetadataPath(state.location, entry['metadata-file']),
          pathCache,
        )
      ),
    );
    for (const path of [
      ...[...files].filter((file) =>
        !metadataHistory.has(
          locationIdentity(
            resolveMetadataPath(state.location, file),
            pathCache,
          ),
        )
      ),
      ...(state.snapshots ?? []).flatMap((snapshot) => [
        snapshot['manifest-list'],
        snapshot['root-manifest'],
        ...(snapshot.manifests ?? []),
      ].filter((value): value is string => value !== undefined)),
    ]) {
      const resolved = resolveMetadataPath(state.location, path);
      assertLocationWithinRoot(
        warehouse, resolved, 'INVALID_METADATA', pathCache,
      );
      if (options.assertNoReservedLocationOverlap) {
        await options.assertNoReservedLocationOverlap(
          [resolved], pathCache, false,
        );
      } else {
        assertNoReservedPathOverlap(
          new Set([resolved]), reservedLocations, pathCache,
        );
      }
      allowed.add(locationIdentity(resolved, pathCache));
    }
    return allowed;
  };

  return collect(metadata, new Set());
}

function metadataWithAllowedSnapshots(
  state: TableMetadata,
  options: {
    encryption?: EncryptionOptions;
    allowEncryptedSnapshots?: boolean;
  },
): TableMetadata {
  const snapshots = options.allowEncryptedSnapshots === true &&
      options.encryption === undefined
    ? (state.snapshots ?? []).filter(
      (snapshot) => snapshot['key-id'] === undefined,
    )
    : state.snapshots;
  return snapshots === undefined || snapshots === state.snapshots
    ? state
    : { ...state, snapshots };
}

export function assertSnapshotOwnedLocation(
  warehouse: string,
  tableLocation: string,
  path: string,
  metadataRoot: string,
  allowedSnapshotFiles: ReadonlySet<string> | undefined,
  pathCache: StorageLocationPathCache = createStorageLocationPathCache(),
): string {
  const resolved = resolveMetadataPath(tableLocation, path);
  assertLocationWithinRoot(
    warehouse, resolved, 'INVALID_METADATA', pathCache,
  );
  if (
    !allowedSnapshotFiles?.has(locationIdentity(resolved, pathCache)) &&
    !isLocationWithinRoot(tableLocation, resolved, pathCache) &&
    !isLocationWithinRoot(metadataRoot, resolved, pathCache)
  ) {
    throw catalogError(
      'INVALID_METADATA',
      'Table metadata references a path outside its table location',
    );
  }
  return resolved;
}

export function hasSnapshotPathsOutsideLocation(
  metadata: TableMetadata,
  pathCache: StorageLocationPathCache = createStorageLocationPathCache(),
): boolean {
  const paths = [
    ...(metadata.snapshots ?? []).flatMap((snapshot) => [
      snapshot['manifest-list'],
      snapshot['root-manifest'],
      ...(snapshot.manifests ?? []),
    ].filter((value): value is string => value !== undefined)),
    ...[
      ...tableStatisticsEntries(metadata),
      ...(metadata['partition-statistics'] ?? []),
    ].filter(isStatisticsPath).map((file) => file['statistics-path']),
  ];
  return paths.some((path) => {
    try {
      return !isLocationWithinRoot(
        metadata.location,
        resolveMetadataPath(metadata.location, path),
        pathCache,
      );
    } catch {
      return true;
    }
  });
}

function assertNoReservedPathOverlap(
  referencedLocations: ReadonlySet<string>,
  reservedLocations: readonly string[] | undefined,
  pathCache: StorageLocationPathCache,
): void {
  for (const referencedLocation of referencedLocations) {
    if (
      reservedLocations?.some((reservedLocation) =>
        locationsOverlap(referencedLocation, reservedLocation, pathCache)
      )
    ) {
      throw catalogError(
        'INVALID_METADATA',
        'Table metadata references a path overlapping another table',
      );
    }
  }
}
