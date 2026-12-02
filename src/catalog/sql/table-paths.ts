import { catalogError } from '../errors.js';
import type { FileIO } from '../../io/file-io.js';
import { localFileIO } from '../../io/local/file-io.js';
import { resolveMetadataPath } from '../../metadata/location.js';
import type { TableMetadata } from '../../metadata/index.js';
import type { EncryptionOptions } from '../../encryption/index.js';
import {
  isStatisticsPath,
  tableStatisticsEntries,
} from '../../metadata/statistics.js';
import {
  assertLocationWithinRoot,
  isLocationWithinRoot,
  isRemoteMetastorePath,
  locationIdentity,
  locationsOverlap,
  metastoreMetadataRoot,
} from './location.js';
import { DATA_PATH } from '../../table/properties.js';
import { resolveWriteRoot } from '../../io/data-location.js';

function assertTableOwnedPath(
  warehouse: string,
  tableLocation: string,
  path: string,
): void {
  try {
    const resolved = resolveMetadataPath(tableLocation, path);
    assertLocationWithinRoot(tableLocation, resolved, 'INVALID_METADATA');
    assertLocationWithinRoot(warehouse, resolved, 'INVALID_METADATA');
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
    encryption?: EncryptionOptions;
    allowEncryptedSnapshots?: boolean;
    includeSnapshotFiles?: boolean;
    allowedSnapshotFiles?: ReadonlySet<string>;
    reservedLocations?: readonly string[];
    assertNoReservedLocationOverlap?: (
      locations: readonly string[],
    ) => Promise<void>;
  } = {},
): Promise<ReadonlySet<string>> {
  const tableLocation = metadata.location;
  const warehouse = options.warehouse ?? tableLocation;
  assertLocationWithinRoot(warehouse, tableLocation, 'INVALID_METADATA');
  const remote = isRemoteMetastorePath(tableLocation) || io !== localFileIO;
  const metadataRoot = metastoreMetadataRoot(metadata, remote);
  const dataRoot = resolveWriteRoot(
    tableLocation,
    metadata.properties?.[DATA_PATH] ?? 'data',
  );
  assertLocationWithinRoot(warehouse, metadataRoot, 'INVALID_METADATA');
  assertTableOwnedPath(warehouse, tableLocation, dataRoot);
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
  );
  const initialProbeLocations = new Set([
    tableLocation,
    ...referencedLocations,
  ]);
  if (options.assertNoReservedLocationOverlap) {
    await options.assertNoReservedLocationOverlap([...initialProbeLocations]);
  } else {
    assertNoTableLocationOverlap(tableLocation, options.reservedLocations);
    assertNoReservedPathOverlap(
      referencedLocations,
      options.reservedLocations,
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
  );
  if (options.assertNoReservedLocationOverlap) {
    const newProbeLocations = [...referencedLocations].filter((location) =>
      !initialProbeLocations.has(location)
    );
    if (newProbeLocations.length) {
      await options.assertNoReservedLocationOverlap([
        tableLocation,
        ...newProbeLocations,
      ]);
    }
  } else {
    assertNoReservedPathOverlap(
      referencedLocations,
      options.reservedLocations,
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
): Set<string> {
  const locations = new Set(roots);
  if (metadataLocation !== undefined) {
    addWarehouseOwnedLocation(
      locations, warehouse, tableLocation, metadataLocation,
    );
  }
  for (const entry of metadata['metadata-log'] ?? []) {
    assertLocationWithinRoot(
      warehouse,
      resolveMetadataPath(tableLocation, entry['metadata-file']),
      'INVALID_METADATA',
    );
  }
  if (includeSnapshotFiles) {
    for (const file of [
      ...tableStatisticsEntries(metadata),
      ...(metadata['partition-statistics'] ?? []),
    ]) {
      if (isStatisticsPath(file)) {
        addSnapshotOwnedLocation(
          locations,
          warehouse,
          tableLocation,
          file['statistics-path'],
          metadataRoot,
          allowedSnapshotFiles,
        );
      }
    }
    for (const snapshot of metadata.snapshots ?? []) {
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
): void {
  const resolved = resolveMetadataPath(tableLocation, path);
  assertLocationWithinRoot(warehouse, resolved, 'INVALID_METADATA');
  locations.add(resolved);
}

function addSnapshotOwnedLocation(
  locations: Set<string>,
  warehouse: string,
  tableLocation: string,
  path: string,
  metadataRoot: string,
  allowedSnapshotFiles: ReadonlySet<string> | undefined,
): void {
  const resolved = resolveMetadataPath(tableLocation, path);
  assertLocationWithinRoot(warehouse, resolved, 'INVALID_METADATA');
  if (
    !allowedSnapshotFiles?.has(locationIdentity(resolved)) &&
    !isLocationWithinRoot(tableLocation, resolved) &&
    !isLocationWithinRoot(metadataRoot, resolved)
  ) {
    throw catalogError(
      'INVALID_METADATA',
      'Table metadata references a path outside its table location',
    );
  }
  locations.add(resolved);
}

function assertNoTableLocationOverlap(
  tableLocation: string,
  reservedLocations: readonly string[] | undefined,
): void {
  if (
    reservedLocations?.some((reservedLocation) =>
      locationsOverlap(tableLocation, reservedLocation)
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
  },
  includeSnapshotFiles: boolean,
): TableMetadata {
  const encrypted = includeSnapshotFiles &&
    (metadata.snapshots ?? []).some(
      (snapshot) => snapshot['key-id'] !== undefined,
    );
  if (!encrypted || options.encryption !== undefined) {
    return metadata;
  }
  if (options.allowEncryptedSnapshots !== true) {
    throw catalogError(
      'INVALID_METADATA',
      'Encrypted table paths cannot be validated without their key resolver',
    );
  }
  return {
    ...metadata,
    snapshots: (metadata.snapshots ?? []).filter(
      (snapshot) => snapshot['key-id'] === undefined,
    ),
  };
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
): Promise<Set<string>> {
  if (!includeSnapshotFiles) {
    return new Set();
  }
  const { retainedSnapshotFiles } =
    await import('../../maintenance/expiration-files.js');
  const files = await retainedSnapshotFiles(io, metadata, true, encryption);
  const metadataHistory = new Set(
    (metadata['metadata-log'] ?? []).map((entry) =>
      locationIdentity(
        resolveMetadataPath(tableLocation, entry['metadata-file']),
      )
    ),
  );
  for (const path of files) {
    const resolved = resolveMetadataPath(tableLocation, path);
    if (metadataHistory.has(locationIdentity(resolved))) {
      continue;
    }
    addSnapshotOwnedLocation(
      referencedLocations,
      warehouse,
      tableLocation,
      path,
      metadataRoot,
      allowedSnapshotFiles,
    );
  }
  return files;
}

function assertNoReservedPathOverlap(
  referencedLocations: ReadonlySet<string>,
  reservedLocations: readonly string[] | undefined,
): void {
  for (const referencedLocation of referencedLocations) {
    if (
      reservedLocations?.some((reservedLocation) =>
        locationsOverlap(referencedLocation, reservedLocation)
      )
    ) {
      throw catalogError(
        'INVALID_METADATA',
        'Table metadata references a path overlapping another table',
      );
    }
  }
}
