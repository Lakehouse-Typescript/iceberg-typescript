import { catalogError } from '../../errors.js';
import type { FileIO } from '../../../io/files/file-io.js';
import { localFileIO } from '../../../io/local/file-io.js';
import { resolveMetadataPath } from '../../../metadata/location.js';
import type { TableMetadata } from '../../../metadata/index.js';
import type { EncryptionOptions } from '../../../encryption/index.js';
import {
  isStatisticsPath,
  tableStatisticsEntries,
} from '../../../metadata/metrics/statistics.js';
import {
  assertLocationWithinRoot,
  isRemoteMetastorePath,
  locationIdentity,
  locationsOverlap,
  metastoreMetadataRoot,
} from './location.js';
import { DATA_PATH } from '../../../table/properties.js';
import { resolveWriteRoot } from '../../../io/locations/data-location.js';
import { withReadPathValidation } from '../../../io/files/validated-file-io.js';
import {
  createStorageLocationPathCache,
  type StorageLocationPathCache,
} from '../../../io/locations/storage-location.js';
import { assertSnapshotOwnedLocation } from './snapshot-path-guard.js';
export {
  allowedTableSnapshotFiles,
  assertSnapshotOwnedLocation,
  hasSnapshotPathsOutsideLocation,
} from './snapshot-path-guard.js';

type TableSnapshot = NonNullable<TableMetadata['snapshots']>[number];

function assertTableOwnedPath(
  warehouse: string,
  tableLocation: string,
  path: string,
  pathCache: StorageLocationPathCache,
): void {
  try {
    const resolved = resolveMetadataPath(tableLocation, path);
    assertLocationWithinRoot(
      tableLocation, resolved, 'INVALID_METADATA', pathCache,
    );
    assertLocationWithinRoot(
      warehouse, resolved, 'INVALID_METADATA', pathCache,
    );
  } catch (cause) {
    throw catalogError(
      'INVALID_METADATA',
      'Table metadata references a path outside its table location',
      { cause },
    );
  }
}

/** Validate table-owned locations before catalog reads or publishes them. */
export async function validateTablePaths(
  io: FileIO,
  metadata: TableMetadata,
  options: {
    warehouse?: string;
    metadataLocation?: string;
    previousMetadata?: TableMetadata;
    encryption?: EncryptionOptions;
    allowEncryptedSnapshots?: boolean;
    includeSnapshotFiles?: boolean;
    allowedSnapshotFiles?: ReadonlySet<string>;
    reservedLocations?: readonly string[];
    pathCache?: StorageLocationPathCache;
    assertNoReservedLocationOverlap?: (
      locations: readonly string[],
      pathCache: StorageLocationPathCache,
      tableLocationProbe?: boolean,
    ) => Promise<void>;
  } = {},
): Promise<ReadonlySet<string>> {
  const pathCache = options.pathCache ?? createStorageLocationPathCache();
  const tableLocation = metadata.location;
  const warehouse = options.warehouse ?? tableLocation;
  assertLocationWithinRoot(
    warehouse, tableLocation, 'INVALID_METADATA', pathCache,
  );
  const remote = isRemoteMetastorePath(tableLocation) || io !== localFileIO;
  const metadataRoot = metastoreMetadataRoot(metadata, remote);
  const dataRoot = resolveWriteRoot(
    tableLocation,
    metadata.properties?.[DATA_PATH] ?? 'data',
  );
  assertLocationWithinRoot(
    warehouse, metadataRoot, 'INVALID_METADATA', pathCache,
  );
  assertTableOwnedPath(warehouse, tableLocation, dataRoot, pathCache);
  const includeSnapshotFiles = options.includeSnapshotFiles !== false;
  const referencedLocations = metadataLocations(
    metadata,
    tableLocation,
    warehouse,
    [metadataRoot, dataRoot],
    options.metadataLocation,
    includeSnapshotFiles,
    metadataRoot,
    options.allowedSnapshotFiles,
    pathCache,
    options.previousMetadata,
  );
  const initialProbeLocations = new Set([
    tableLocation,
    ...referencedLocations,
  ]);
  if (options.assertNoReservedLocationOverlap) {
    await options.assertNoReservedLocationOverlap(
      [...initialProbeLocations], pathCache,
    );
  } else {
    assertNoTableLocationOverlap(
      tableLocation, options.reservedLocations, pathCache,
    );
    assertNoReservedPathOverlap(
      referencedLocations,
      options.reservedLocations,
      pathCache,
    );
  }

  const snapshotMetadata = metadataForSnapshotValidation(
    metadata, options, includeSnapshotFiles,
  );
  const files = await snapshotFileLocations(
    io,
    snapshotMetadata,
    options.encryption,
    includeSnapshotFiles,
    warehouse,
    tableLocation,
    metadataRoot,
    options.allowedSnapshotFiles,
    referencedLocations,
    pathCache,
  );
  if (options.assertNoReservedLocationOverlap) {
    const newProbeLocations = [...referencedLocations].filter((location) =>
      !initialProbeLocations.has(location)
    );
    if (newProbeLocations.length) {
      await options.assertNoReservedLocationOverlap([
        tableLocation,
        ...newProbeLocations,
      ], pathCache);
    }
  } else {
    assertNoReservedPathOverlap(
      new Set([...referencedLocations].filter((location) =>
        !initialProbeLocations.has(location)
      )),
      options.reservedLocations,
      pathCache,
    );
  }
  return files;
}

function metadataLocations(
  metadata: TableMetadata,
  tableLocation: string,
  warehouse: string,
  roots: readonly string[],
  metadataLocation: string | undefined,
  includeSnapshotFiles: boolean,
  metadataRoot: string,
  allowedSnapshotFiles: ReadonlySet<string> | undefined,
  pathCache: StorageLocationPathCache,
  previousMetadata?: TableMetadata,
): Set<string> {
  const locations = new Set(roots);
  if (metadataLocation !== undefined) {
    addWarehouseOwnedLocation(
      locations, warehouse, tableLocation, metadataLocation,
      pathCache,
    );
  }
  const previousMetadataHistory = new Set(
    previousMetadata?.location === tableLocation
      ? (previousMetadata['metadata-log'] ?? []).map((entry) =>
        locationIdentity(
          resolveMetadataPath(tableLocation, entry['metadata-file']),
          pathCache,
        )
      )
      : [],
  );
  for (const entry of metadata['metadata-log'] ?? []) {
    const location = resolveMetadataPath(
      tableLocation, entry['metadata-file'],
    );
    if (previousMetadataHistory.has(locationIdentity(location, pathCache))) {
      continue;
    }
    assertLocationWithinRoot(
      warehouse, location, 'INVALID_METADATA', pathCache,
    );
  }
  if (includeSnapshotFiles) {
    const previousStatistics = new Set(
      previousMetadata?.location === tableLocation
        ? [
          ...tableStatisticsEntries(previousMetadata),
          ...(previousMetadata['partition-statistics'] ?? []),
        ].filter(isStatisticsPath).map((file) =>
          locationIdentity(
            resolveMetadataPath(tableLocation, file['statistics-path']),
            pathCache,
          )
        )
        : [],
    );
    for (const file of [
      ...tableStatisticsEntries(metadata),
      ...(metadata['partition-statistics'] ?? []),
    ]) {
      if (isStatisticsPath(file)) {
        const location = resolveMetadataPath(
          tableLocation, file['statistics-path'],
        );
        if (previousStatistics.has(locationIdentity(location, pathCache))) {
          continue;
        }
        addSnapshotOwnedLocation(
          locations,
          warehouse,
          tableLocation,
          location,
          metadataRoot,
          allowedSnapshotFiles,
          pathCache,
        );
      }
    }
    const previousSnapshotIds = unchangedSnapshotIds(
      metadata, previousMetadata,
    );
    for (const snapshot of metadata.snapshots ?? []) {
      if (previousSnapshotIds.has(snapshot['snapshot-id'])) {
        continue;
      }
      for (const path of [
        snapshot['manifest-list'],
        snapshot['root-manifest'],
        ...(snapshot.manifests ?? []),
      ]) {
        if (path !== undefined) {
          addSnapshotOwnedLocation(
            locations,
            warehouse,
            tableLocation,
            path,
            metadataRoot,
            allowedSnapshotFiles,
            pathCache,
          );
        }
      }
    }
  }
  return locations;
}

function addWarehouseOwnedLocation(
  locations: Set<string>,
  warehouse: string,
  tableLocation: string,
  path: string,
  pathCache: StorageLocationPathCache,
): void {
  const resolved = resolveMetadataPath(tableLocation, path);
  assertLocationWithinRoot(
    warehouse, resolved, 'INVALID_METADATA', pathCache,
  );
  locations.add(resolved);
}

function addSnapshotOwnedLocation(
  locations: Set<string>,
  warehouse: string,
  tableLocation: string,
  path: string,
  metadataRoot: string,
  allowedSnapshotFiles: ReadonlySet<string> | undefined,
  pathCache: StorageLocationPathCache,
): void {
  locations.add(assertSnapshotOwnedLocation(
    warehouse,
    tableLocation,
    path,
    metadataRoot,
    allowedSnapshotFiles,
    pathCache,
  ));
}

function assertNoTableLocationOverlap(
  tableLocation: string,
  reservedLocations: readonly string[] | undefined,
  pathCache: StorageLocationPathCache,
): void {
  if (
    reservedLocations?.some((reservedLocation) =>
      locationsOverlap(tableLocation, reservedLocation, pathCache)
    )
  ) {
    throw catalogError(
      'INVALID_ARGUMENT',
      'Table locations must not overlap',
    );
  }
}

function metadataForSnapshotValidation(
  metadata: TableMetadata,
  options: {
    encryption?: EncryptionOptions;
    allowEncryptedSnapshots?: boolean;
    previousMetadata?: TableMetadata;
  },
  includeSnapshotFiles: boolean,
): TableMetadata {
  const unchangedIds = unchangedSnapshotIds(
    metadata, options.previousMetadata,
  );
  const snapshots = (metadata.snapshots ?? []).filter((snapshot) =>
    !unchangedIds.has(snapshot['snapshot-id'])
  );
  const encrypted = includeSnapshotFiles &&
    snapshots.some(
      (snapshot) => snapshot['key-id'] !== undefined,
    );
  if (!encrypted || options.encryption !== undefined) {
    return options.previousMetadata === undefined
      ? metadata
      : { ...metadata, snapshots };
  }
  if (options.allowEncryptedSnapshots !== true) {
    throw catalogError(
      'INVALID_METADATA',
      'Encrypted table paths cannot be validated without their key resolver',
    );
  }
  return {
    ...metadata,
    snapshots: snapshots.filter(
      (snapshot) => snapshot['key-id'] === undefined,
    ),
  };
}

function unchangedSnapshotIds(
  metadata: TableMetadata,
  previousMetadata: TableMetadata | undefined,
): ReadonlySet<TableSnapshot['snapshot-id']> {
  if (
    previousMetadata?.location !== metadata.location ||
    !previousMetadata.snapshots?.length ||
    !metadata.snapshots?.length
  ) {
    return new Set();
  }
  const previousById = new Map<TableSnapshot['snapshot-id'], TableSnapshot>();
  for (const previous of previousMetadata.snapshots) {
    previousById.set(previous['snapshot-id'], previous);
  }
  const unchanged = new Set<TableSnapshot['snapshot-id']>();
  for (const snapshot of metadata.snapshots) {
    const previous = previousById.get(snapshot['snapshot-id']);
    if (previous && sameSnapshotPaths(snapshot, previous)) {
      unchanged.add(snapshot['snapshot-id']);
    }
  }
  return unchanged;
}

function sameSnapshotPaths(
  snapshot: TableSnapshot,
  previous: TableSnapshot,
): boolean {
  const paths = snapshot.manifests ?? [];
  const previousPaths = previous.manifests ?? [];
  return snapshot['snapshot-id'] === previous['snapshot-id'] &&
    snapshot['manifest-list'] === previous['manifest-list'] &&
    snapshot['root-manifest'] === previous['root-manifest'] &&
    snapshot['key-id'] === previous['key-id'] &&
    paths.length === previousPaths.length &&
    paths.every((path, index) => path === previousPaths[index]);
}

async function snapshotFileLocations(
  io: FileIO,
  metadata: TableMetadata,
  encryption: EncryptionOptions | undefined,
  includeSnapshotFiles: boolean,
  warehouse: string,
  tableLocation: string,
  metadataRoot: string,
  allowedSnapshotFiles: ReadonlySet<string> | undefined,
  referencedLocations: Set<string>,
  pathCache: StorageLocationPathCache,
): Promise<Set<string>> {
  if (!includeSnapshotFiles) {
    return new Set();
  }
  const { retainedSnapshotFiles } =
    await import('../../../maintenance/expiration/files.js');
  const files = await retainedSnapshotFiles(
    withReadPathValidation(io, (path) => assertSnapshotOwnedLocation(
      warehouse,
      tableLocation,
      path,
      metadataRoot,
      allowedSnapshotFiles,
      pathCache,
    )),
    metadata,
    true,
    encryption,
  );
  const metadataHistory = new Set(
    (metadata['metadata-log'] ?? []).map((entry) =>
      locationIdentity(
        resolveMetadataPath(tableLocation, entry['metadata-file']),
        pathCache,
      )
    ),
  );
  for (const path of files) {
    const resolved = resolveMetadataPath(tableLocation, path);
    if (metadataHistory.has(locationIdentity(resolved, pathCache))) {
      continue;
    }
    addSnapshotOwnedLocation(
      referencedLocations,
      warehouse,
      tableLocation,
      path,
      metadataRoot,
      allowedSnapshotFiles,
      pathCache,
    );
  }
  return files;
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
