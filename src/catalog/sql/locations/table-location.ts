import { readTableMetadata } from '../../../table/local/metadata-cache.js';
import { string } from '../../../metadata/index.js';
import type { WritableFileIO } from '../../../io/files/file-io.js';
import type {
  CatalogTableLocation,
  ListTableLocationsOptions,
  TableIdentifier,
} from '../../types.js';

export interface TableLocationIndexEntry {
  identifier: TableIdentifier;
  metadataLocation: string;
  location: string;
}

export interface TableLocationCleanupEntry {
  identifier: TableIdentifier;
  metadataLocation: string;
}

export interface ResolvedTableLocation {
  result: CatalogTableLocation;
  toIndex?: TableLocationIndexEntry;
  toClean?: TableLocationCleanupEntry;
}

function rowString(
  row: Record<string, unknown>,
  key: string,
): string | undefined {
  const value = row[key];
  return typeof value === 'string' ? value : undefined;
}

function tableIdentifier(row: Record<string, unknown>): TableIdentifier {
  const namespace = rowString(row, 'table_namespace');
  return {
    namespace: namespace ? namespace.split('.') : [],
    name: string(row.table_name, 'table name'),
  };
}

function namespaceLocationResult(
  row: Record<string, unknown>,
  include: boolean,
): Pick<CatalogTableLocation, 'namespaceLocation'> | {} {
  if (!include) {
    return {};
  }
  return { namespaceLocation: rowString(row, 'indexed_namespace_location') };
}

export async function resolveIndexedTableLocation(
  io: WritableFileIO,
  row: Record<string, unknown>,
  options: ListTableLocationsOptions,
): Promise<ResolvedTableLocation> {
  options.signal?.throwIfAborted();
  const identifier = tableIdentifier(row);
  const metadataLocation = rowString(row, 'metadata_location');
  const namespaceResult = namespaceLocationResult(
    row,
    options.includeNamespaceLocation === true,
  );
  const result: CatalogTableLocation = {
    identifier,
    metadataLocation,
    location: undefined,
    ...namespaceResult,
  };
  if (!metadataLocation || options.metadataOnly) {
    return { result };
  }

  const indexedMetadataLocation = rowString(
    row,
    'indexed_metadata_location',
  );
  const indexedLocation = rowString(row, 'indexed_table_location');
  const cachedLocation = indexedMetadataLocation === metadataLocation
    ? indexedLocation
    : undefined;
  if (cachedLocation !== undefined) {
    const toClean = options.overlappingLocation === undefined
      ? undefined
      : { identifier, metadataLocation };
    return {
      result: { ...result, location: cachedLocation },
      ...(toClean && { toClean }),
    };
  }

  const recovered = await readIndexedTableLocation(
    io,
    identifier,
    metadataLocation,
    indexedMetadataLocation,
    indexedLocation,
    options.signal,
  );
  return {
    result: { ...result, location: recovered.location },
    ...(recovered.toIndex && { toIndex: recovered.toIndex }),
  };
}

async function readIndexedTableLocation(
  io: WritableFileIO,
  identifier: TableIdentifier,
  metadataLocation: string,
  indexedMetadataLocation: string | undefined,
  indexedLocation: string | undefined,
  signal: AbortSignal | undefined,
): Promise<{
  location?: string | undefined;
  toIndex?: TableLocationIndexEntry;
}> {
  try {
    const metadata = await readTableMetadata(io, metadataLocation);
    if (
      indexedLocation !== undefined &&
      indexedMetadataLocation !== undefined &&
      indexedMetadataLocation !== metadataLocation &&
      metadata.location !== indexedLocation
    ) {
      return { location: indexedLocation };
    }
    const location = typeof metadata.location === 'string' && metadata.location
      ? metadata.location
      : undefined;
    return {
      location,
      ...(location !== undefined && {
        toIndex: { identifier, metadataLocation, location },
      }),
    };
  } catch (error) {
    if (signal?.aborted) {
      throw signal.reason ?? error;
    }
    return {};
  }
}
