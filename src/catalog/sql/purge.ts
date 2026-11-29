import { GC_ENABLED } from '../../table/properties.js';
import { IcebergError } from '../../errors.js';
import type { EncryptionOptions } from '../../encryption/index.js';
import {
  fileIdentityKey, remoteObjectIdentity, remoteObjectKey,
} from '../../io/file-identity.js';
import type { WritableFileIO } from '../../io/file-io.js';
import { isLocalFileIO } from '../../io/local/file-io.js';
import { isMissingFile, localFileIdentities } from '../../io/local/path.js';
import { isRecord } from '../../metadata/values.js';
import type { TableMetadata } from '../../metadata/index.js';
import { parseMetadata } from '../../metadata/index.js';
import { metadataPointerPaths } from './retention.js';
import type { MetadataPointerRow } from './retention.js';

export interface TablePurgeOptions {
  purge: true;
  encryption?: EncryptionOptions;
}

export type TableDropOptions = boolean | TablePurgeOptions | { purge: false };

export function isTablePurge(
  options: TableDropOptions,
): options is true | TablePurgeOptions {
  if (typeof options === 'boolean') {
    return options;
  }
  if (isRecord(options) && Object.hasOwn(options, 'purge')) {
    const purge = options.purge;
    if (typeof purge === 'boolean') {
      return purge;
    }
  }
  throw new IcebergError('INVALID_ARGUMENT', 'Expected a boolean purge option');
}

export class TablePurgeError extends AggregateError {
  readonly icebergCode = 'PURGE_INCOMPLETE';

  constructor(
    readonly metadataLocation: string,
    readonly pendingFiles: string[],
    errors: unknown[],
  ) {
    super(
      errors,
      'The catalog dropped the table but could not purge all of its files',
    );
    this.name = 'TablePurgeError';
  }
}

async function planMetastorePurge(
  io: WritableFileIO,
  metadata: TableMetadata,
  location: string,
  options: true | TablePurgeOptions,
): Promise<string[]> {
  if (
    (metadata.properties?.[GC_ENABLED] ?? 'true').toLowerCase() !== 'true'
  ) {
    return [];
  }
  const { retainedSnapshotFiles } =
    await import('../../maintenance/expiration-files.js');
  const files = await retainedSnapshotFiles(
    io,
    metadata,
    true,
    typeof options === 'object' ? options.encryption : undefined,
  );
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
  }

  return {
    locations: [...locations],
    remotePaths: [...remotePaths],
    checkLocal: localKeys.size > 0,
    shares(pointers: Iterable<MetadataPointerRow, unknown, unknown>): boolean {
      for (const path of metadataPointerPaths(pointers)) {
        const remote = remoteObjectKey(path);
        if (locations.has(path) || (remote && remoteKeys.has(remote))) {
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
  files: string[],
  metadataLocation: string,
): Promise<void> {
  const errors: unknown[] = [];
  const pending: string[] = [];
  for (const path of files) {
    try {
      await io.delete(path);
    } catch (error) {
      if (isMissingFile(error)) {
        continue;
      }
      errors.push(error);
      pending.push(path);
    }
  }
  if (errors.length) {
    throw new TablePurgeError(metadataLocation, pending, errors);
  }
}

export async function purgeMetastoreTable(
  io: WritableFileIO,
  location: string,
  options: true | TablePurgeOptions,
  drop: (
    references: (() => ReturnType<typeof purgeMetadataReferences>) | undefined,
  ) => boolean | Promise<boolean>,
): Promise<boolean> {
  const metadata = parseMetadata(await io.read(location));
  const files = await planMetastorePurge(io, metadata, location, options);
  const references = files.length
    ? () => purgeMetadataReferences(io, metadata, location)
    : undefined;
  const shared = await drop(references);
  if (!shared) {
    await purgeMetastoreFiles(io, files, location);
  }
  return true;
}
