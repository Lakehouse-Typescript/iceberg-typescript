import { GC_ENABLED } from '../../../table/properties.js';
import { catalogError, tablePurgeError } from '../../errors.js';
import type { EncryptionOptions } from '../../../encryption/index.js';
import { withReadSignal } from '../../../io/files/file-io.js';
import {
  fileIdentityKey, remoteObjectIdentity, remoteObjectKey,
} from '../../../io/files/identity.js';
import {
  normalizeRemoteStorageLocation,
} from '../../../io/locations/storage-location-remote.js';
import type { WritableFileIO } from '../../../io/files/file-io.js';
import { isLocalFileIO } from '../../../io/local/file-io.js';
import { isMissingFile, localFileIdentities } from '../../../io/local/path.js';
import { isRecord } from '../../../metadata/schema/values.js';
import type { TableMetadata } from '../../../metadata/index.js';
import {
  forgetRemoteTableMetadata, getCachedTableMetadata, readTableMetadata,
} from '../../../table/local/metadata-cache.js';
import { metadataPointerPaths } from './retention.js';
import type { MetadataPointerRow } from './retention.js';
import { validateTablePaths } from '../locations/table-paths.js';
import type { DropTableOptions } from '../../api.js';
import type { CatalogOperationOptions } from '../../types.js';

export { TablePurgeError } from '../../errors.js';

export interface TablePurgeOptions extends CatalogOperationOptions {
  purge: true;
  /** @internal Pointer precondition supplied by a scoped catalog purge. */
  expectedMetadataLocation?: string;
  encryption?: EncryptionOptions;
  /** Storage access scoped by the caller to this table's location. */
  fileIO?: WritableFileIO;
  /** Check planned paths before removing the catalog entry. */
  validateFiles?: (files: readonly string[]) => void | Promise<void>;
}

export type TableDropOptions = DropTableOptions | TablePurgeOptions;

export function isTablePurge(
  options: TableDropOptions,
): options is TablePurgeOptions {
  if (
    !isRecord(options) ||
    (options.purge !== undefined && typeof options.purge !== 'boolean')
  ) {
    throw catalogError(
      'INVALID_ARGUMENT', 'Table drop purge option must be a boolean',
    );
  }
  return options.purge === true;
}

async function planMetastorePurge(
  metadata: TableMetadata,
  location: string,
  retained: ReadonlySet<string>,
): Promise<string[]> {
  if (
    (metadata.properties?.[GC_ENABLED] ?? 'true').toLowerCase() !== 'true'
  ) {
    return [];
  }
  const files = new Set(retained);
  files.delete(location);
  return [...files, location];
}

export function purgeMetadataReferences(
  io: WritableFileIO,
  metadata: TableMetadata,
  location: string,
) {
  const locations = new Set([
    location,
    ...(metadata['metadata-log'] ?? []).map((entry) => entry['metadata-file']),
  ]);
  const local = isLocalFileIO(io);
  const localKeys = new Set<string>();
  const remoteKeys = new Set<string>();
  const remotePaths = new Set<string>();
  const remoteAliases = new Set<string>();
  let remoteAliasesComplete = true;
  for (const path of locations) {
    const remote = remoteObjectIdentity(path);
    if (remote) {
      remoteKeys.add(fileIdentityKey(remote));
      remotePaths.add(remote.path);
    } else if (local) {
      for (const key of localFileIdentities(path)) {
        localKeys.add(key);
      }
    }
    const normalized = normalizeRemoteStorageLocation(path);
    if (normalized && normalized.path !== '/') {
      for (const origin of normalized.indexOrigins) {
        remoteAliases.add(origin + normalized.path);
      }
    } else if (
      normalized ||
      (/^[a-z][a-z\d+.-]*:\/\//iu.test(path) &&
        !/^file:/iu.test(path))
    ) {
      remoteAliasesComplete = false;
    }
  }

  return {
    locations: [...locations],
    remoteAliases: [...remoteAliases],
    remoteAliasesComplete,
    remotePaths: [...remotePaths],
    checkLocal: localKeys.size > 0,
    shares(pointers: Iterable<MetadataPointerRow, unknown, unknown>): boolean {
      for (const path of metadataPointerPaths(pointers)) {
        const remote = remoteObjectKey(path);
        if (
          locations.has(path) || remoteAliases.has(path) ||
          (remote && remoteKeys.has(remote))
        ) {
          return true;
        }
        if (localKeys.size) {
          for (const key of localFileIdentities(path)) {
            if (localKeys.has(key)) {
              return true;
            }
          }
        }
      }
      return false;
    },
  };
}

async function purgeMetastoreFiles(
  io: WritableFileIO,
  cacheIO: WritableFileIO,
  files: string[],
  metadataLocation: string,
  signal?: AbortSignal,
): Promise<void> {
  const forget = (path: string) => {
    forgetRemoteTableMetadata(io, path);
    if (cacheIO !== io) {
      forgetRemoteTableMetadata(cacheIO, path);
    }
  };
  if (files.length > 1 && io.deleteFiles) {
    try {
      await io.deleteFiles(files, signal);
      for (const path of files) {
        forget(path);
      }
      return;
    } catch {
      signal?.throwIfAborted();
    }
  }
  const errors: unknown[] = [];
  const pending: string[] = [];
  const batchSize = io.deleteFiles ? 32 : 16;
  for (let offset = 0; offset < files.length; offset += batchSize) {
    signal?.throwIfAborted();
    const batch = files.slice(offset, offset + batchSize);
    const results = await Promise.allSettled(batch.map(async (path) => {
      signal?.throwIfAborted();
      try {
        await io.delete(path);
        forget(path);
      } catch (error) {
        if (isMissingFile(error)) {
          forget(path);
          return;
        }
        throw error;
      }
    }));
    signal?.throwIfAborted();
    for (let index = 0; index < results.length; index += 1) {
      const result = results[index];
      if (result?.status === 'rejected') {
        errors.push(result.reason);
        const path = batch[index];
        if (path !== undefined) {
          pending.push(path);
        }
      }
    }
  }
  if (errors.length) {
    throw tablePurgeError(metadataLocation, pending, errors);
  }
}

export async function purgeMetastoreTable(
  io: WritableFileIO,
  location: string,
  options: true | TablePurgeOptions,
  drop: (
    references: (() => ReturnType<typeof purgeMetadataReferences>) | undefined,
  ) => boolean | Promise<boolean>,
  catalogOptions: {
    warehouse?: string;
    finish?: (filesRemoved: boolean) => void | Promise<void>;
    reservedLocations?: readonly string[];
    assertNoReservedLocationOverlap?: (
      locations: readonly string[],
    ) => Promise<void>;
  } = {},
): Promise<boolean> {
  const signal = typeof options === 'object' ? options.signal : undefined;
  signal?.throwIfAborted();
  const purgeIO = typeof options === 'object'
    ? options.fileIO ?? io
    : io;
  const readIO = withReadSignal(purgeIO, signal);
  const metadata = getCachedTableMetadata(io, location) ??
    await readTableMetadata(readIO, location);
  signal?.throwIfAborted();
  const retained = await validateTablePaths(readIO, metadata, {
    ...(catalogOptions.warehouse !== undefined && {
      warehouse: catalogOptions.warehouse,
    }),
    metadataLocation: location,
    ...(catalogOptions.reservedLocations !== undefined && {
      reservedLocations: catalogOptions.reservedLocations,
    }),
    ...(catalogOptions.assertNoReservedLocationOverlap !== undefined && {
      assertNoReservedLocationOverlap:
        catalogOptions.assertNoReservedLocationOverlap,
    }),
    ...(typeof options === 'object' && options.encryption !== undefined && {
      encryption: options.encryption,
    }),
  });
  const files = await planMetastorePurge(
    metadata, location, retained,
  );
  if (typeof options === 'object') {
    await options.validateFiles?.(Object.freeze([...files]));
  }
  signal?.throwIfAborted();
  const references = files.length
    ? () => purgeMetadataReferences(io, metadata, location)
    : undefined;
  const shared = await drop(references);
  if (!shared) {
    await purgeMetastoreFiles(purgeIO, io, files, location, signal);
  }
  await catalogOptions.finish?.(files.length > 0 && !shared);
  return true;
}
