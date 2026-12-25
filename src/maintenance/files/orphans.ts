import { OrphanFileCleanupError } from '../../commit/errors.js';
import {
  GC_ENABLED, METADATA_PATH, DATA_PATH,
} from '../../table/properties.js';
import { isAbsolute, resolve, sep } from 'node:path';
import {
  childLocation,
  literalHadoopPath,
  resolveWriteRoot,
} from '../../io/locations/data-location.js';
import {
  fileIdentityKey,
  remoteFileIdentity,
} from '../../io/files/identity.js';
import type { FileIdentity } from '../../io/files/identity.js';
import type { EncryptionOptions } from '../../encryption/index.js';
import { IcebergError } from '../../errors.js';
import { retainedSnapshotFiles } from '../expiration/files.js';
import { withReadSignal } from '../../io/files/file-io.js';
import type {
  FileIO,
  ListedFile,
  WritableFileIO,
} from '../../io/files/file-io.js';
import { localCleanupTarget, localPath } from '../../io/local/path.js';
import type { TableMetadata } from '../../metadata/index.js';
import { millisecondsPerDay } from '../../units/time.js';

export interface OrphanFileCleanupOptions {
  olderThan?: number | Date;
  location?: string;
  dryRun?: boolean;
  /** Caller-authorized table directory or storage prefix for deletion. */
  trustedLocation?: string;
  inventory?:
    | Iterable<ListedFile, unknown, unknown>
    | AsyncIterable<ListedFile, unknown, unknown>;
  encryption?: EncryptionOptions;
  signal?: AbortSignal;
}

export interface OrphanFileCleanupResult {
  metadataLocation: string;
  candidates: string[];
  deleted: string[];
  skipped: string[];
}

export { OrphanFileCleanupError } from '../../commit/errors.js';

async function fileIdentity(location: string): Promise<FileIdentity> {
  if (
    isAbsolute(location) ||
    /^file:(?:\/(?!\/)|\/\/\/|\/\/localhost\/)/i.test(location)
  ) {
    const resolved = await localCleanupTarget(location);
    const path = resolved?.target ??
      resolve(literalHadoopPath(location) ?? localPath(location));
    return { storage: 'file', path: path.split(sep).join('/') };
  }
  const remote = remoteFileIdentity(location);
  if (!remote) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `Invalid orphan file location ${location}`,
    );
  }
  return remote;
}

function withinDirectory(directory: FileIdentity, file: FileIdentity): boolean {
  return (
    directory.storage === file.storage &&
    file.path.startsWith(directory.path.replace(/\/+$/, '') + '/')
  );
}

function sameOrWithinDirectory(
  directory: FileIdentity,
  location: FileIdentity,
): boolean {
  return directory.storage === location.storage && (
    directory.path.replace(/\/+$/, '') ===
      location.path.replace(/\/+$/, '') ||
    withinDirectory(directory, location)
  );
}

async function cleanupDirectory(
  table: TableMetadata,
  options: OrphanFileCleanupOptions,
  trustedLocation: string | undefined,
  identityFor: typeof fileIdentity,
) {
  const location = options.location ?? table.location;
  const directory = await identityFor(location);
  let trusted: FileIdentity | undefined;
  if (trustedLocation !== undefined) {
    trusted = await identityFor(trustedLocation);
    if (!sameOrWithinDirectory(trusted, directory)) {
      throw new IcebergError(
        'ACCESS_DENIED',
        'Orphan cleanup location is outside the trustedLocation',
      );
    }
  }
  if (options.location !== undefined) {
    const roots = [table.location];
    for (const property of [DATA_PATH, METADATA_PATH]) {
      const path = table.properties?.[property];
      if (path !== undefined) {
        roots.push(resolveWriteRoot(table.location, path));
      }
    }
    const parent = await Promise.all(roots.map(identityFor));
    if (!parent.some((root) => sameOrWithinDirectory(root, directory))) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        'Orphan file cleanup location must be within the table or a ' +
          'configured storage location',
      );
    }
  }
  return { location, directory, trusted };
}

function cleanupSettings(
  io: Pick<WritableFileIO, 'deleteFileIfUnchanged'>,
  table: TableMetadata,
  options: OrphanFileCleanupOptions,
  localTableDirectory: string | undefined,
) {
  const now = Date.now();
  const olderThan =
    options.olderThan instanceof Date
      ? options.olderThan.getTime()
      : (options.olderThan ?? now - 3 * millisecondsPerDay);
  if (!Number.isSafeInteger(olderThan) || olderThan > now) {
    throw new IcebergError('INVALID_ARGUMENT', 'Invalid orphan file cutoff');
  }
  const signal = options.signal;
  signal?.throwIfAborted();
  const dryRun = options.dryRun ?? true;
  if (
    !dryRun &&
    (table.properties?.[GC_ENABLED] ?? 'true').toLowerCase() !== 'true'
  ) {
    throw new IcebergError(
      'INVALID_OPERATION',
      'Orphan file deletion requires gc.enabled=true',
    );
  }
  const deleteFile = io.deleteFileIfUnchanged;
  if (!dryRun && !deleteFile) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      'Orphan file deletion requires conditional deletion support in FileIO',
    );
  }
  const trustedLocation = options.trustedLocation ?? localTableDirectory;
  if (
    !dryRun &&
    (typeof trustedLocation !== 'string' || !trustedLocation.trim())
  ) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'Orphan file deletion requires a caller-authorized trustedLocation',
    );
  }
  return { olderThan, signal, dryRun, deleteFile, trustedLocation };
}

interface CandidateOptions {
  directory: FileIdentity;
  retainedKeys: Set<string>;
  retainedPaths: Set<string>;
  identityFor(path: string): Promise<FileIdentity>;
  olderThan: number;
  dryRun: boolean;
  signal: AbortSignal | undefined;
}

async function collectOrphanFiles(
  listing:
    | AsyncIterable<ListedFile, unknown, unknown>
    | Iterable<ListedFile, unknown, unknown>,
  {
    directory, retainedKeys, retainedPaths, identityFor, olderThan, dryRun,
    signal,
  }: CandidateOptions,
): Promise<Map<string, ListedFile>> {
  const candidates = new Map<string, ListedFile>();
  for await (const file of listing) {
    signal?.throwIfAborted();
    if (
      typeof file.path !== 'string' ||
      !Number.isFinite(file.lastModifiedMs)
    ) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        'Invalid orphan file inventory entry',
      );
    }
    if (file.lastModifiedMs >= olderThan) {
      continue;
    }
    if (/^(?:s3[an]?|gs):\/\//i.test(file.path) && /[?#]/.test(file.path)) {
      continue;
    }
    const identity = await identityFor(file.path);
    if (!withinDirectory(directory, identity) || identity.path.endsWith('/')) {
      continue;
    }
    const relative = identity.path
      .slice(directory.path.replace(/\/+$/, '').length + 1)
      .split('/');
    if (
      relative.some((part) => part.startsWith('.')) ||
      relative.at(-1) === 'version-hint.text'
    ) {
      continue;
    }
    const key = fileIdentityKey(identity);
    if (retainedKeys.has(key)) {
      continue;
    }
    if (retainedPaths.has(identity.path)) {
      throw new IcebergError(
        'INVALID_OPERATION',
        `Storage prefix of ${file
          .path} differs from a retained file at the same path`,
      );
    }
    const previous = candidates.get(key);
    if (
      previous &&
      (previous.lastModifiedMs !== file.lastModifiedMs ||
        previous.version !== file.version)
    ) {
      throw new IcebergError(
        'FILE_PRECONDITION_FAILED',
        `File changed during orphan listing at ${file.path}`,
      );
    }
    if (!dryRun && (!file.version || file.version === '*')) {
      throw new IcebergError(
        'INVALID_RESPONSE',
        `Missing storage version for orphan file ${file.path}`,
      );
    }
    if (!previous) {
      candidates.set(key, { ...file });
    }
  }
  return candidates;
}

export async function removeOrphanFiles(
  io: FileIO & Pick<WritableFileIO, 'deleteFileIfUnchanged'>,
  table: TableMetadata,
  metadataLocation: string,
  options: OrphanFileCleanupOptions,
  validate: () => Promise<void>,
  local?: {
    directory: string;
    runBatch(work: () => Promise<void>): Promise<void>;
  },
  checkLocation?: (location: string) => void,
): Promise<OrphanFileCleanupResult> {
  const { olderThan, signal, dryRun, deleteFile, trustedLocation } =
    cleanupSettings(io, table, options, local?.directory);
  const identityFor = (path: string) => {
    checkLocation?.(path);
    return fileIdentity(path);
  };
  const { location, directory, trusted } = await cleanupDirectory(
    table,
    options,
    dryRun ? undefined : trustedLocation,
    identityFor,
  );
  const listing = options.inventory ?? io.listFiles?.(location, signal);
  if (!listing) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      'Orphan file cleanup requires a file inventory or listing ' +
        'support in FileIO',
    );
  }

  const retained = await retainedSnapshotFiles(
    withReadSignal(io, signal),
    table,
    true,
    options.encryption,
  );
  retained.add(metadataLocation);
  retained.add(childLocation(table.location, 'metadata/version-hint.text'));
  const retainedKeys = new Set<string>();
  const retainedPaths = new Set<string>();
  for (const path of retained) {
    signal?.throwIfAborted();
    const identity = await identityFor(path);
    retainedKeys.add(fileIdentityKey(identity));
    retainedPaths.add(identity.path);
  }

  const candidates = await collectOrphanFiles(listing, {
    directory, retainedKeys, retainedPaths, identityFor, olderThan, dryRun,
    signal,
  });
  signal?.throwIfAborted();
  const result: OrphanFileCleanupResult = {
    metadataLocation,
    candidates: [...candidates.values()].map((file) => file.path),
    deleted: [],
    skipped: [],
  };
  if (!trusted || !deleteFile || !candidates.size) {
    return result;
  }
  const entries = candidates.entries();
  const deleteBatch = async () => {
    await validate();
    for (let index = 0; index < 100; index++) {
      signal?.throwIfAborted();
      const next = entries.next();
      if (next.done) {
        return;
      }
      const [key, file] = next.value;
      const current = await identityFor(file.path);
      const deleted = withinDirectory(trusted, current) &&
        fileIdentityKey(current) === key &&
        (await deleteFile.call(io, file, signal));
      (deleted ? result.deleted : result.skipped).push(file.path);
    }
  };
  try {
    while (result.deleted.length + result.skipped.length < candidates.size) {
      signal?.throwIfAborted();
      if (local) {
        await local.runBatch(deleteBatch);
      } else {
        await deleteBatch();
      }
    }
  } catch (error) {
    if (!result.deleted.length && !result.skipped.length) {
      throw error;
    }
    throw new OrphanFileCleanupError(result, error);
  }
  return result;
}
