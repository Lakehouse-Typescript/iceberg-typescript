import { catalogError } from '../../errors.js';
import {
  remoteObjectKey,
} from '../../../io/files/identity.js';
import { withReadSignal } from '../../../io/files/file-io.js';
import type { ListedFile, WritableFileIO } from '../../../io/files/file-io.js';
import { readMetadataArtifact } from '../../../io/local/file-io.js';
import { parseMetadata } from '../../../metadata/index.js';
import {
  forgetRemoteTableMetadata,
} from '../../../table/local/metadata-cache.js';
import {
  canCleanRemoteMetadata,
  metadataReferences,
} from './retention.js';
import type {
  CleanupJob,
  CleanupPointer,
  CleanupQueue,
  MetadataCleanupOptions,
  MetadataCleanupResult,
} from './retention.js';

type RemoteMetadataCleanupIO = WritableFileIO & Required<
  Pick<WritableFileIO, 'listFiles' | 'deleteFileIfUnchanged'>
>;

async function referencedMetadata(
  pointers: CleanupPointer[],
  io: WritableFileIO,
  signal?: AbortSignal,
): Promise<Set<string>> {
  const retained = new Set<string>();
  const scoped = withReadSignal(io, signal);
  for (const { table, location, previous } of pointers) {
    signal?.throwIfAborted();
    const state = table
      ? parseMetadata(await readMetadataArtifact(scoped, location))
      : undefined;
    for (const key of metadataReferences(
      previous ? [location, previous] : [location],
      state,
    )) {
      retained.add(key);
    }
  }
  return retained;
}

async function findCleanupFile(
  io: RemoteMetadataCleanupIO,
  job: CleanupJob,
  signal?: AbortSignal,
): Promise<(ListedFile & { version: string }) | undefined> {
  const directory = job.path.slice(0, job.path.lastIndexOf('/'));
  for await (const file of io.listFiles(directory, signal)) {
    if (
      remoteObjectKey(file.path) !== job.key || !file.version ||
      file.version === '*' || !Number.isFinite(file.lastModifiedMs)
    ) {
      continue;
    }
    const state = parseMetadata(await readMetadataArtifact(
      withReadSignal(io, signal), job.path,
    ));
    const uuid = state['table-uuid']?.toLowerCase();
    const sameTable = uuid
      ? uuid === job.uuid
      : state['format-version'] === 1 && state.location === job.tableLocation;
    if (sameTable) {
      return { ...file, path: job.path, version: file.version };
    }
    return;
  }
}

export async function drainMetadataCleanup(
  queue: CleanupQueue,
  io: WritableFileIO,
  { limit = 100, signal }: MetadataCleanupOptions,
): Promise<MetadataCleanupResult> {
  if (!Number.isSafeInteger(limit) || limit < 1) {
    throw catalogError(
      'INVALID_ARGUMENT', 'Invalid metadata cleanup limit',
    );
  }
  if (!canCleanRemoteMetadata(io)) {
    throw catalogError(
      'UNSUPPORTED_FEATURE',
      'Metadata cleanup requires listings and conditional deletion',
    );
  }
  signal?.throwIfAborted();
  const result: MetadataCleanupResult = {
    deleted: 0, skipped: 0, deferred: 0, failures: [],
  };
  let snapshot: Promise<{
    pointers: CleanupPointer[];
    retained: Set<string>;
  }> | undefined;
  for (const job of await queue.jobs(limit)) {
    signal?.throwIfAborted();
    try {
      let file = job.file;
      if (!file) {
        snapshot ??= queue.pointers().then(async (pointers) => ({
          pointers,
          retained: await referencedMetadata(pointers, io, signal),
        }));
        const { pointers, retained } = await snapshot;
        const candidate = retained.has(job.key)
          ? undefined
          : await findCleanupFile(io, job, signal);
        signal?.throwIfAborted();
        if (!candidate || !(await queue.claim(job.key, candidate, pointers))) {
          result.deferred++;
          await queue.defer(job.key);
          continue;
        }
        file = candidate;
      }
      signal?.throwIfAborted();
      const deleted = await io.deleteFileIfUnchanged(file, signal);
      await queue.complete(job.key);
      if (deleted) {
        forgetRemoteTableMetadata(io, file.path);
        result.deleted++;
      } else {
        result.skipped++;
      }
    } catch (error) {
      signal?.throwIfAborted();
      result.failures.push({ path: job.path, error });
      await queue.defer(job.key);
    }
  }
  return result;
}
