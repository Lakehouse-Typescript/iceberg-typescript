import { requiredValue } from '../../../required-value.js';
import {
  catalogCommitConflictError, catalogError,
} from '../../errors.js';
import { lstatSync, realpathSync, statSync, unlinkSync } from 'node:fs';
import { lstat } from 'node:fs/promises';
import { remoteObjectKey } from '../../../io/files/identity.js';
import type { ListedFile, WritableFileIO } from '../../../io/files/file-io.js';
import {
  type CommitConflictError,
  metadataCleanupEnabled,
} from '../../../table/local/metadata.js';
import {
  isMissingFile, localCleanupTarget, localFilePaths,
} from '../../../io/local/path.js';
import { parseMetadata } from '../../../metadata/index.js';
import type { TableMetadata } from '../../../metadata/index.js';
import {
  localFileIO, readMetadataArtifact,
} from '../../../io/local/file-io.js';
import {
  forgetRemoteTableMetadata,
} from '../../../table/local/metadata-cache.js';

export interface MetadataHistoryChange {
  before: TableMetadata;
  after: TableMetadata;
}

export function retainedMetadataPaths(
  states: readonly TableMetadata[],
): Set<string> {
  return new Set(
    states.flatMap((state) =>
      (state['metadata-log'] ?? []).map((entry) => entry['metadata-file']),
    ),
  );
}

export interface MetadataPointerRow {
  metadata_location?: unknown;
  previous_metadata_location?: unknown;
}

export function* metadataPointerPaths(
  rows: Iterable<MetadataPointerRow, unknown, unknown>,
): Generator<string, void, unknown> {
  for (const {
    metadata_location: metadataLocation,
    previous_metadata_location: previousMetadataLocation,
  } of rows) {
    if (typeof metadataLocation === 'string') {
      yield metadataLocation;
    }
    if (typeof previousMetadataLocation === 'string') {
      yield previousMetadataLocation;
    }
  }
}

export function addMetadataPointerPaths(
  paths: Set<string>,
  rows: Iterable<MetadataPointerRow, unknown, unknown>,
): void {
  for (const path of metadataPointerPaths(rows)) {
    paths.add(path);
  }
}

interface MetadataRemoval {
  path: string;
  target: string;
  dev: bigint;
  ino: bigint;
}

interface RemoteMetadataRemoval {
  key: string;
  file: ListedFile;
}

interface MetadataCandidate {
  location: string;
  before: TableMetadata;
}

export function canCleanRemoteMetadata(
  io: WritableFileIO,
): io is WritableFileIO & Required<
  Pick<WritableFileIO, 'listFiles' | 'deleteFileIfUnchanged'>
> {
  return Boolean(io.listFiles && io.deleteFileIfUnchanged);
}

function remoteKeys(
  locations: Iterable<string, unknown, unknown>,
): Set<string> {
  const keys = new Set<string>();
  for (const path of locations) {
    const key = remoteObjectKey(path);
    if (key) {
      keys.add(key);
    }
  }
  return keys;
}

function sameTable(before: TableMetadata, old: TableMetadata): boolean {
  const oldUuid = old['table-uuid']?.toLowerCase();
  return oldUuid === undefined
    ? old['format-version'] === 1 && before.location === old.location
    : oldUuid === before['table-uuid']?.toLowerCase();
}

export function assertLocalMetadataPresent(location: string): void {
  for (const path of localFilePaths(location)) {
    try {
      if (statSync(path).isFile()) {
        return;
      }
    } catch (error) {
      if (!isMissingFile(error)) {
        throw error;
      }
    }
  }
  throw catalogError(
    'FILE_NOT_FOUND',
    'Registered metadata file no longer exists at ' + location,
  );
}

async function planRemoteRemovals(
  io: WritableFileIO,
  directories: ReadonlyMap<string, Map<string, MetadataCandidate[]>>,
): Promise<RemoteMetadataRemoval[]> {
  const removals = new Map<string, RemoteMetadataRemoval>();
  for (const [directory, candidates] of directories) {
    try {
      for await (const file of requiredValue(
        io.listFiles,
        "planRemoteRemovals io.listFiles value",
      )(directory)) {
        const key = remoteObjectKey(file.path);
        if (
          !key || removals.has(key) || !file.version || file.version === '*' ||
          !Number.isFinite(file.lastModifiedMs)
        ) {
          continue;
        }
        const location = await checkedMetadataLocation(
          io, candidates.get(key) ?? [],
        );
        if (location) {
          removals.set(key, { key, file: { ...file, path: location } });
        }
      }
    } catch {
      // Cleanup is best effort after publication.
    }
  }
  return [...removals.values()];
}

async function checkedMetadataLocation(
  io: WritableFileIO,
  candidates: readonly MetadataCandidate[],
): Promise<string | undefined> {
  for (const { location, before } of candidates) {
    try {
      const old = parseMetadata(await readMetadataArtifact(io, location));
      if (sameTable(before, old)) {
        return location;
      }
    } catch {
      // A stale listing or inaccessible object leaves the file intact.
    }
  }
}

export async function planMetadataRemovals(
  changes: readonly MetadataHistoryChange[],
  retained: ReadonlySet<string>,
  io: WritableFileIO,
  includeRemote = true,
): Promise<{ local: MetadataRemoval[]; remote: RemoteMetadataRemoval[] }> {
  const removals = new Map<string, MetadataRemoval>();
  const directories = new Map<string, Map<string, MetadataCandidate[]>>();
  const retainedObjects = remoteKeys(retained);
  for (const { before, after } of changes) {
    if (!metadataCleanupEnabled(after)) {
      continue;
    }
    for (const { 'metadata-file': location } of before['metadata-log'] ?? []) {
      if (retained.has(location)) {
        continue;
      }
      const key = remoteObjectKey(location);
      if (key) {
        if (
          includeRemote &&
          canCleanRemoteMetadata(io) &&
          !retainedObjects.has(key)
        ) {
          const directory = location.slice(0, location.lastIndexOf('/'));
          const candidates = directories.get(directory) ??
            new Map<string, MetadataCandidate[]>();
          const matches = candidates.get(key) ?? [];
          matches.push({ location, before });
          candidates.set(key, matches);
          directories.set(directory, candidates);
        }
        continue;
      }
      try {
        const path = await localCleanupTarget(location);
        if (!path || removals.has(path.path)) {
          continue;
        }
        const identity = await lstat(path.path, { bigint: true });
        const old = parseMetadata(await localFileIO.read(location));
        if (!sameTable(before, old)) {
          continue;
        }
        removals.set(path.path, {
          ...path,
          dev: identity.dev,
          ino: identity.ino,
        });
      } catch {
        // Cleanup is best effort after publication.
      }
    }
  }
  return {
    local: [...removals.values()],
    remote: await planRemoteRemovals(io, directories),
  };
}

export async function deleteUnreferencedRemoteMetadata(
  io: WritableFileIO,
  removals: readonly RemoteMetadataRemoval[],
  locations: Iterable<string, unknown, unknown>,
): Promise<void> {
  const protectedObjects = remoteKeys(locations);
  for (const { key, file } of removals) {
    if (!protectedObjects.has(key)) {
      try {
        if (await io.deleteFileIfUnchanged?.(file)) {
          forgetRemoteTableMetadata(io, file.path);
        }
      } catch {
        // Cleanup is best effort after publication.
      }
    }
  }
}

export function deleteUnreferencedMetadata(
  removals: readonly MetadataRemoval[],
  locations: Iterable<string, unknown, unknown>,
): void {
  const protectedPaths = new Set<string>();
  for (const location of locations) {
    for (const path of localFilePaths(location)) {
      try {
        protectedPaths.add(realpathSync(path));
      } catch (error) {
        if (!isMissingFile(error)) {
          throw error;
        }
      }
    }
  }
  for (const { path, target, dev, ino } of removals) {
    if (protectedPaths.has(target)) {
      continue;
    }
    try {
      const current = lstatSync(path, { bigint: true });
      if (current.dev === dev && current.ino === ino) {
        unlinkSync(path);
      }
    } catch {
      // A missing or inaccessible old file does not change the commit result.
    }
  }
}

export interface MetadataCleanupOptions {
  limit?: number;
  signal?: AbortSignal;
}

export interface MetadataCleanupResult {
  deleted: number;
  skipped: number;
  deferred: number;
  failures: { path: string; error: unknown }[];
}

export const cleanupTable = 'iceberg_metadata_cleanup';

export const createCleanupTable = `CREATE TABLE IF NOT EXISTS ${cleanupTable} (
  object_key TEXT PRIMARY KEY, catalog_name TEXT NOT NULL, location TEXT
  NOT NULL, table_uuid TEXT, table_location TEXT NOT NULL, version TEXT,
  modified_ms DOUBLE PRECISION, complete INTEGER NOT NULL DEFAULT 0,
  retry_after DOUBLE PRECISION NOT NULL DEFAULT 0
)`;

export const selectCleanupJobs =
  `SELECT object_key, location, table_uuid, table_location, version,
    modified_ms FROM ${cleanupTable} WHERE catalog_name = ? AND complete = 0
    AND retry_after <= ? ORDER BY retry_after, object_key LIMIT ?`;

export const insertCleanupJob =
  `INSERT INTO ${cleanupTable}
    (object_key, catalog_name, location, table_uuid, table_location)
    VALUES (?, ?, ?, ?, ?) ON CONFLICT (object_key) DO NOTHING`;

export const claimCleanupJob =
  `UPDATE ${cleanupTable} SET version = ?, modified_ms = ?
    WHERE object_key = ? AND version IS NULL AND complete = 0`;

export const completeCleanupJob =
  `UPDATE ${cleanupTable} SET complete = 1 WHERE object_key = ?`;

export const deferCleanupJob =
  `UPDATE ${cleanupTable} SET retry_after = ? WHERE object_key = ?
    AND complete = 0`;

export const heldCleanupClaim =
  `SELECT 1 FROM ${cleanupTable} WHERE object_key = ? AND version IS NOT NULL`;

export type MetadataCleanupCandidate = [
  key: string, catalog: string, location: string, uuid: string | null,
  tableLocation: string,
];

export function metadataCleanupCandidates(
  catalog: string,
  changes: readonly MetadataHistoryChange[],
): MetadataCleanupCandidate[] {
  const result = new Map<string, MetadataCleanupCandidate>();
  for (const { before, after } of changes) {
    if (!metadataCleanupEnabled(after)) {
      continue;
    }
    const retained = metadataReferences([], after);
    for (const { 'metadata-file': path } of before['metadata-log'] ?? []) {
      const key = remoteObjectKey(path);
      if (key && !retained.has(key)) {
        result.set(key, [
          key, catalog, path, before['table-uuid']?.toLowerCase() ?? null,
          before.location,
        ]);
      }
    }
  }
  return [...result.values()];
}

export function metadataReferences(
  locations: Iterable<string, unknown, unknown>,
  metadata?: TableMetadata,
): Set<string> {
  const keys = remoteKeys(locations);
  for (const entry of metadata?.['metadata-log'] ?? []) {
    const key = remoteObjectKey(entry['metadata-file']);
    if (key) {
      keys.add(key);
    }
  }
  return keys;
}

export function metadataCleanupConflict(): CommitConflictError {
  return catalogCommitConflictError('Table metadata is claimed for cleanup');
}

export interface CleanupPointer {
  location: string;
  previous: string | null;
  table: boolean;
}

export function cleanupPointers(
  rows: readonly Record<string, unknown>[],
): CleanupPointer[] {
  return rows.map((row) => {
    if (
      typeof row.metadata_location !== 'string' ||
      (row.previous_metadata_location !== null &&
        typeof row.previous_metadata_location !== 'string')
    ) {
      throw catalogError('INVALID_METADATA', 'Invalid cleanup pointer');
    }
    return {
      location: row.metadata_location,
      previous: row.previous_metadata_location,
      table: row.iceberg_type == null || row.iceberg_type === 'TABLE',
    };
  });
}

export interface CleanupJob {
  key: string;
  path: string;
  uuid: string | null;
  tableLocation: string;
  file?: ListedFile;
}

export function cleanupJobs(
  rows: readonly Record<string, unknown>[],
): CleanupJob[] {
  return rows.map((row) => {
    if (
      typeof row.object_key !== 'string' || typeof row.location !== 'string' ||
      (row.table_uuid !== null && typeof row.table_uuid !== 'string') ||
      typeof row.table_location !== 'string'
    ) {
      throw catalogError(
        'INVALID_METADATA', 'Invalid metadata cleanup job',
      );
    }
    const { location: path, version, modified_ms: lastModifiedMs } = row;
    const fileVersion = typeof version === 'string' ? version : undefined;
    const fileModifiedMs = typeof lastModifiedMs === 'number' &&
        Number.isFinite(lastModifiedMs)
      ? lastModifiedMs
      : undefined;
    if (
      version !== null &&
      (fileVersion === undefined || fileModifiedMs === undefined)
    ) {
      throw catalogError(
        'INVALID_METADATA', 'Invalid cleanup file version',
      );
    }
    return {
      key: row.object_key,
      path,
      uuid: row.table_uuid,
      tableLocation: row.table_location,
      ...(fileVersion !== undefined && fileModifiedMs !== undefined && {
        file: {
          path,
          version: fileVersion,
          lastModifiedMs: fileModifiedMs,
        },
      }),
    };
  });
}

export interface CleanupQueue {
  jobs(limit: number): Promise<CleanupJob[]>;
  pointers(): Promise<CleanupPointer[]>;
  claim(
    key: string, file: ListedFile & { version: string },
    pointers: CleanupPointer[],
  ): Promise<boolean>;
  complete(key: string): Promise<void>;
  defer(key: string): Promise<void>;
}
