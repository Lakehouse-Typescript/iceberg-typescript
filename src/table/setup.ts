import { ENCRYPTION_KEY_ID } from './properties.js';
import { IcebergError } from '../errors.js';
import { isAbsolute, resolve } from 'node:path';
import { literalHadoopPath } from '../io/locations/data-location.js';
import type { EncryptionWriteOptions } from '../encryption/index.js';
import { cleanupFiles } from '../io/files/file-io.js';
import { localFileIO } from '../io/local/file-io.js';
import { LocalCommitUnknownError, metadataCodec } from './local/metadata.js';
import { localPath } from '../io/local/path.js';
import type { LocalTableCommit } from './local/transaction.js';
import { propertyInt, serializeTableMetadata } from '../metadata/index.js';
import type {
  CreateMetadataOptions,
  DeepReadonly,
  Schema,
  TableMetadata,
} from '../metadata/index.js';
import type { WritableFileIO } from '../io/files/file-io.js';
import {
  prepareInitialMetadata,
  wireMetadata,
} from '../metadata/schema/schema-json.js';
import { TransactionFiles } from '../commit/transaction-files.js';
import { type WriteControl } from '../write/control.js';
import { validateLegacyWriteSchemas } from '../metadata/schema/field-values.js';

export function tablePath(location: string | URL): string {
  if (
    location instanceof URL ||
    /^file:/i.test(location) ||
    isAbsolute(location)
  ) {
    return resolve(localPath(location));
  }
  if (/^[a-z][a-z0-9+.-]*:/i.test(location)) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `Invalid local table location ${location}`,
    );
  }
  return resolve(location);
}

export async function cleanupFailedCommit(
  io: WritableFileIO,
  files: string[],
  error: unknown,
  control?: WriteControl,
): Promise<void> {
  if (
    !(error instanceof LocalCommitUnknownError) ||
    control?.failedBeforeCommit(error)
  ) {
    await cleanupFiles(io, files);
  }
}

export interface LocalSnapshotPublication {
  branch: string;
  encryption?: EncryptionWriteOptions | undefined;
  stageOnly?: boolean;
  control?: WriteControl;
  waitForFinalWrite?: (() => Promise<void>) | undefined;
}

export function metadataHistory(
  base: TableMetadata,
  location: string,
  properties = base,
) {
  const limit = propertyInt(
    properties,
    'write.metadata.previous-versions-max',
    100,
  );
  return [
    ...(base['metadata-log'] ?? []),
    { 'timestamp-ms': base['last-updated-ms'], 'metadata-file': location },
  ].slice(-Math.max(1, limit));
}

export function prepareLocalTableMetadata(
  location: string,
  schema: Schema | DeepReadonly<Schema>,
  options: CreateMetadataOptions,
  legacyDefaults = false,
) {
  const prepared = prepareInitialMetadata(
    location, schema, options, 2, legacyDefaults,
  );
  validateLocalCreation(prepared.state);
  return prepared;
}

function validateLocalCreation(state: TableMetadata): void {
  const version = state['format-version'];
  const master = state.properties?.[ENCRYPTION_KEY_ID];
  if (
    master !== undefined &&
    (version < 3 || typeof master !== 'string' || !master)
  ) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      'Table encryption requires an Iceberg v3 master key ID',
    );
  }
}

export interface LocalTableVersion {
  version: number;
  state: TableMetadata;
  location: string;
}

export interface LocalTableCommitStore {
  io?: WritableFileIO;
  load(): Promise<LocalTableVersion>;
  commit(
    expected: string,
    version: number,
    contents: string,
    codec: ReturnType<typeof metadataCodec>,
    state: TableMetadata,
    previous?: TableMetadata,
    beforeCommit?: () => Promise<void>,
  ): Promise<string>;
}

export const openLocalTableStore = Symbol('openLocalTableStore');

export const openLocalTableDraft = Symbol('openLocalTableDraft');

export const cleanupLocalExpiredFiles = Symbol('cleanupLocalExpiredFiles');

export function localTransactionFiles(
  io: WritableFileIO = localFileIO,
): TransactionFiles {
  return new TransactionFiles(io, (location) => {
    try {
      return resolve(literalHadoopPath(location) ?? localPath(location));
    } catch {
      return location;
    }
  });
}

export function localTableCommit(
  metadata: TableMetadata,
  version: number,
): LocalTableCommit {
  validateLegacyWriteSchemas(metadata);
  const codec = metadataCodec(metadata.properties);
  return {
    ...serializeTableMetadata(
      wireMetadata(metadata), 2, { tableLocation: metadata.location },
    ),
    codec,
    version,
  };
}

export interface LocalTableOptions {
  /**
   * Allow writes through a copied metadata directory to the original table
   * location. This does not move or rewrite any existing files.
   */
  allowLocationMismatch?: boolean;
  /**
   * Buffered writes close files before publication, but leave the OS to flush
   * them to storage.
   */
  durability?: 'sync' | 'buffered';
}

export function syncLocalFiles(options: LocalTableOptions): boolean {
  const { durability } = options;
  if (durability === undefined || durability === 'sync') {
    return true;
  }
  if (durability === 'buffered') {
    return false;
  }
  throw new IcebergError('INVALID_ARGUMENT', 'Invalid local table durability');
}
