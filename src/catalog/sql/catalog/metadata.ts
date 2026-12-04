import { INT_MAX } from '../../../metadata/schema/values.js';
import { METADATA_COMPRESSION_CODEC } from '../../../table/properties.js';
import {
  encodeMetadataFile, metadataCodec,
} from '../../../table/local/metadata-files.js';
import {
  stringifyIcebergJson,
  type TableMetadata,
} from '../../../metadata/index.js';
import { catalogCommitConflictError, catalogError } from '../../errors.js';
import { isMissingFile } from '../../../io/files/file-error.js';
import { awaitWithSignal } from '../../../runtime/abort.js';
import type {
  LocalTable,
  LocalTableCommitStore,
} from '../../../table/local-table.js';
import { randomUUID } from 'node:crypto';
import {
  localFileIO,
  readMetadataArtifact,
  writeMetadataArtifact,
} from '../../../io/local/file-io.js';
import type { FileIO, WritableFileIO } from '../../../io/files/file-io.js';
import { parseFunctionMetadata } from '../../../function-metadata/index.js';
import type { FunctionMetadata } from '../../../function-metadata/index.js';
import {
  metastoreDirectory,
  metastoreLocation,
  metastoreMetadataRoot,
  assertLocationWithinRoot,
  isLocationWithinRoot,
} from '../locations/location.js';
import { validateTablePaths } from '../locations/table-paths.js';
import { parseViewMetadata } from '../../view.js';
import type { ViewMetadata } from '../../view.js';

export async function loadMetastoreTable(
  store: LocalTableCommitStore,
  signal?: AbortSignal,
): Promise<LocalTable> {
  const { openStoredLocalTable } = await import(
    '../../../table/local-table.js'
  );
  signal?.throwIfAborted();
  return awaitWithSignal(openStoredLocalTable(store), signal);
}

export async function readMetastorePointer<T>(
  location: string | undefined,
  pointer: () => string | undefined | Promise<string | undefined>,
  read: (location: string) => Promise<T>,
  description: string,
): Promise<{ metadata: T; metadataLocation: string }> {
  while (location !== undefined) {
    try {
      return { metadata: await read(location), metadataLocation: location };
    } catch (error) {
      if (!isMissingFile(error)) {
        throw error;
      }
      const newer = await pointer();
      if (newer === location) {
        throw error;
      }
      location = newer;
    }
  }
  throw catalogError('CATALOG_NOT_FOUND', description);
}

export async function readMetastoreViewMetadata(
  io: FileIO,
  location: string,
  warehouse?: string,
): Promise<ViewMetadata> {
  if (warehouse !== undefined) {
    assertViewPathWithinWarehouse(warehouse, location);
  }
  const metadata = parseViewMetadata(await readMetadataArtifact(io, location));
  if (warehouse !== undefined) {
    assertViewPathWithinWarehouse(warehouse, metadata.location);
  }
  return metadata;
}

export async function readMetastoreFunctionMetadata(
  io: FileIO,
  location: string,
): Promise<FunctionMetadata> {
  return parseFunctionMetadata(await readMetadataArtifact(io, location));
}

export function metastoreMetadataVersion(location: string): number {
  const value = location
    .slice(location.lastIndexOf('/') + 1)
    .match(/^(\d+)-/)?.[1];
  const number = Number(value);
  return Number.isSafeInteger(number) && number <= INT_MAX ? number : -1;
}

export async function stageMetastoreMetadata(
  version: number,
  contents: string,
  codec: ReturnType<typeof metadataCodec>,
  state: Parameters<typeof metastoreMetadataRoot>[0],
  io: WritableFileIO = localFileIO,
  warehouse?: string,
): Promise<string> {
  if (version > INT_MAX) {
    throw catalogError(
      'DATA_SIZE_LIMIT',
      'Metastore metadata version exceeds the Java range',
    );
  }
  const name =
    String(version).padStart(5, '0') +
    '-' +
    randomUUID() +
    (codec === 'gzip' ? '.gz.metadata.json' : '.metadata.json');
  const metadataRoot = metastoreMetadataRoot(state, io !== localFileIO);
  if (isTableMetadata(state)) {
    const tableWarehouse = warehouse ?? state.location;
    assertLocationWithinRoot(
      tableWarehouse, state.location, 'INVALID_METADATA',
    );
    assertLocationWithinRoot(tableWarehouse, metadataRoot, 'INVALID_METADATA');
    await validateTablePaths(io, state, {
      warehouse: tableWarehouse,
      allowEncryptedSnapshots: true,
      includeSnapshotFiles: false,
    });
  } else if ('view-uuid' in state) {
    const viewWarehouse = warehouse ?? state.location;
    assertViewPathWithinWarehouse(viewWarehouse, state.location);
    assertViewPathWithinWarehouse(viewWarehouse, metadataRoot);
  }
  const location = metastoreLocation(
    metadataRoot,
    name,
  );
  if (isTableMetadata(state)) {
    assertLocationWithinRoot(
      warehouse ?? state.location, location, 'INVALID_METADATA',
    );
  } else if ('view-uuid' in state) {
    assertViewPathWithinWarehouse(warehouse ?? state.location, location);
  }
  const encoded = encodeMetadataFile(contents, codec);
  if (version === 0) {
    await io.write(location, encoded);
  } else {
    await writeMetadataArtifact(io, location, encoded);
  }
  return location;
}

function assertViewPathWithinWarehouse(
  warehouse: string,
  location: string,
): void {
  if (!isLocationWithinRoot(warehouse, location)) {
    throw catalogError(
      'INVALID_METADATA',
      'View metadata references a location outside the warehouse',
    );
  }
}

export function isTableMetadata(
  state: Parameters<typeof metastoreMetadataRoot>[0],
): state is TableMetadata {
  return 'format-version' in state &&
    !('view-uuid' in state) &&
    !('function-uuid' in state);
}

type MetastoreObjectState = Parameters<typeof metastoreMetadataRoot>[0];

export function encodeMetastoreObject(
  state: MetastoreObjectState,
  remote: boolean,
) {
  metastoreDirectory(state.location, remote);
  return {
    contents: stringifyIcebergJson(state, 2),
    codec: metadataCodec({
      [METADATA_COMPRESSION_CODEC]: 'gzip',
      ...state.properties,
    }),
  };
}

export async function updateMetastoreObject<
  State extends { location?: string | undefined },
>(
  base: { metadata: State; metadataLocation: string },
  expectedMetadataLocation: string | undefined,
  kind: 'View' | 'Function',
  update: (state: State) => State,
  publish: (
    version: number, state: State & { location: string },
  ) => Promise<string>,
): Promise<{ metadata: State; metadataLocation: string }> {
  if (
    expectedMetadataLocation !== undefined &&
    expectedMetadataLocation !== base.metadataLocation
  ) {
    throw catalogCommitConflictError(
      `${kind} metadata changed during the commit`,
    );
  }
  const metadata = update(base.metadata);
  if (metadata === base.metadata) {
    return base;
  }
  const { location } = metadata;
  if (location === undefined || (kind === 'Function' && !location)) {
    throw catalogError(
      'INVALID_METADATA',
      `A catalog ${kind.toLowerCase()} needs a metadata location`,
    );
  }
  const version = metastoreMetadataVersion(base.metadataLocation) + 1;
  const metadataLocation = await publish(version, { ...metadata, location });
  return { metadata, metadataLocation };
}
