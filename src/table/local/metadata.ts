import { coordinateLocalFiles, ownedName } from './coordination.js';
import type { LocalImports } from './imports.js';
import { randomUuid } from '../../runtime/random.js';
import fs, { mkdir, stat } from 'node:fs/promises';
import { dirname, join } from 'node:path';
import {
  CommitConflictError,
  LocalCommitUnknownError,
  MetadataReplacementError,
} from '../../commit/errors.js';
import { IcebergError, hasErrorCode } from '../../errors.js';
import { localFileLocation } from '../../metadata/location.js';
import { parseMetadata } from '../../metadata/index.js';
import type { TableMetadata } from '../../metadata/index.js';

import {
  claimPath, encodeMetadataFile, listMetadata, metadataPath, removeFile,
  removeOldMetadata, removePublicationCopies, syncLocalDirectory,
  updateVersionHint, writeStaged,
} from './metadata-files.js';
import type {
  LocalMetadata, MetadataCodec, MetadataIdentity,
} from './metadata-files.js';

export {
  metadataCleanupEnabled, metadataCodec, syncLocalDirectory, writeStaged,
} from './metadata-files.js';
export type { MetadataIdentity } from './metadata-files.js';

export {
  CommitConflictError,
  LocalCommitUnknownError,
  MetadataReplacementError,
} from '../../commit/errors.js';

interface StagedMetadata {
  identity: MetadataIdentity;
  bytes: Buffer;
  codec: MetadataCodec;
  state: TableMetadata;
  copy?: string;
}

async function completePublication(
  directory: string,
  published: LocalMetadata,
  syncFiles: boolean,
  known?: TableMetadata,
): Promise<(LocalMetadata & { removedCopies: boolean }) | undefined> {
  let identity = published.identity;
  if (!identity) {
    try {
      identity = await stat(published.path, { bigint: true });
    } catch (error) {
      if (hasErrorCode(error, 'ENOENT')) {
        return;
      }
      throw error;
    }
  }
  const { ready, copies } = await updateVersionHint(
    directory,
    published.version,
    syncFiles,
  );
  if (syncFiles) {
    await syncLocalDirectory(directory);
  }
  // A stalled publisher must lose its link source before the published file can
  // be pruned.
  const removedCopies = await removePublicationCopies(
    directory,
    copies,
    published.version,
  );
  if (removedCopies && ready) {
    await removeOldMetadata(directory, published, known);
  }
  await removeFile(claimPath(directory, published.version));
  return { ...published, identity, removedCopies };
}

function sameMetadataFile(
  first: MetadataIdentity,
  second: MetadataIdentity,
): boolean {
  return (
    first.ino === second.ino &&
    first.dev === second.dev &&
    first.birthtimeNs === second.birthtimeNs &&
    first.mtimeNs === second.mtimeNs &&
    first.size === second.size
  );
}

async function inspectClaim(
  copy: string,
  known?: StagedMetadata,
): Promise<{
  codec: MetadataCodec;
  state?: TableMetadata;
}> {
  if (
    known &&
    sameMetadataFile(known.identity, await stat(copy, { bigint: true }))
  ) {
    return { codec: known.codec, state: known.state };
  }

  const input = await fs.open(copy, 'r');
  try {
    const header = Buffer.alloc(2);
    await input.read(header, 0, header.length, 0);
    const codec = header[0] === 0x1f && header[1] === 0x8b ? 'gzip' : 'none';
    return { codec };
  } finally {
    await input.close();
  }
}

async function finishClaim(
  directory: string,
  version: number,
  known?: StagedMetadata,
  syncFiles = true,
): Promise<LocalMetadata | undefined> {
  const claim = claimPath(directory, version);
  const copy =
    known?.copy ??
    join(directory, `.v${version}.${randomUuid()}.metadata.publish`);
  if (!known?.copy) {
    try {
      await fs.link(claim, copy);
    } catch (error) {
      if (hasErrorCode(error, 'ENOENT')) {
        return;
      }
      throw error;
    }
  }

  let removedCopies = false;
  try {
    // A stale writer can reuse the claim path after the winner publishes.
    const [{ codec, state }, { published, copies }] =
      await Promise.all([inspectClaim(copy, known), listMetadata(directory)]);
    const current = published?.version ?? 0;
    if (published && current > version) {
      removedCopies = await removePublicationCopies(directory, copies, current);
      await removeFile(claim);
      return published;
    }

    let candidate = published;
    let candidateState: TableMetadata | undefined;
    if (current < version) {
      if (version !== current + 1) {
        throw new IcebergError(
          'INVALID_OPERATION',
          `Cannot recover metadata version ${version} after version ${current}`,
        );
      }
      const path = metadataPath(directory, version, codec);
      candidate = { path, version };
      try {
        await fs.link(copy, path);
        candidateState = state;
      } catch (error) {
        if (!hasErrorCode(error, 'EEXIST')) {
          throw error;
        }
      }
    }
    if (!candidate) {
      return;
    }
    const completed = await completePublication(
      directory,
      candidate,
      syncFiles,
      candidateState,
    );
    removedCopies = completed?.removedCopies === true;
    return completed;
  } catch (error) {
    if (hasErrorCode(error, 'ENOENT')) {
      return;
    }
    throw error;
  } finally {
    if (!removedCopies) {
      await removeFile(copy);
    }
  }
}

async function latestMetadata(
  directory: string,
  allowReadOnly = false,
): Promise<LocalMetadata | undefined> {
  for (;;) {
    const { published, claimed, copies } = await listMetadata(directory);
    try {
      if (!claimed || claimed < (published?.version ?? 0)) {
        if (published && copies.length) {
          await removePublicationCopies(directory, copies, published.version);
        }
        if (claimed) {
          await removeFile(claimPath(directory, claimed));
        }
        return published;
      }
      const recovered = await finishClaim(directory, claimed);
      if (recovered) {
        return recovered;
      }
    } catch (error) {
      if (
        allowReadOnly &&
        ['EACCES', 'EPERM', 'EROFS'].some((code) => hasErrorCode(error, code))
      ) {
        const latest = (await listMetadata(directory)).published;
        if (latest) {
          return latest;
        }
      }
      throw error;
    }
    // Another process can finish and remove the claim while we open it.
  }
}

export async function openMetadata(
  directory: string,
): Promise<
  | (LocalMetadata & { state: TableMetadata; identity: MetadataIdentity })
  | undefined
> {
  const options = { tableLocation: localFileLocation(dirname(directory)) };
  let current = await latestMetadata(directory, true);
  while (current) {
    try {
      const input = await fs.open(current.path, 'r');
      try {
        const [bytes, identity] = await Promise.all([
          input.readFile(),
          input.stat({ bigint: true }),
        ]);
        return { ...current, state: parseMetadata(bytes, options), identity };
      } finally {
        await input.close();
      }
    } catch (error) {
      if (!hasErrorCode(error, 'ENOENT')) {
        throw error;
      }
      const newer = await latestMetadata(directory, true);
      if (!newer || newer.version <= current.version) {
        throw error;
      }
      current = newer;
    }
  }
}

export async function createLocalMetadata(
  directory: string,
  contents: string,
  codec: MetadataCodec,
  metadata: TableMetadata,
  syncFiles: boolean,
  signal?: AbortSignal,
): Promise<{ location: string; identity: MetadataIdentity }> {
  signal?.throwIfAborted();
  const created = await mkdir(directory, { recursive: true });
  signal?.throwIfAborted();
  if (syncFiles && created !== undefined) {
    await syncLocalDirectory(directory, created);
  }
  signal?.throwIfAborted();
  return commitMetadata(directory, 1, contents, codec, metadata, {
    syncFiles,
    signal,
  });
}

const rejectedLinkCodes = [
  'EACCES', 'EDQUOT', 'ELOOP', 'EMLINK', 'ENAMETOOLONG', 'ENOSPC', 'ENOSYS',
  'ENOTDIR', 'ENOTSUP', 'EOPNOTSUPP', 'EPERM', 'EROFS', 'EXDEV',
];

async function claimMetadata(
  directory: string,
  version: number,
  path: string,
  temporaryPath: string,
  identity: MetadataIdentity,
): Promise<void> {
  const claim = claimPath(directory, version);
  try {
    await fs.link(temporaryPath, claim);
  } catch (error) {
    if (rejectedLinkCodes.some((code) => hasErrorCode(error, code))) {
      throw error;
    }
    let observed: MetadataIdentity | undefined;
    let published: LocalMetadata | undefined;
    try {
      try {
        observed = await stat(claim, { bigint: true });
      } catch (cause) {
        if (!hasErrorCode(cause, 'ENOENT')) {
          throw cause;
        }
      }
      if (observed && sameMetadataFile(identity, observed)) {
        return;
      }
      ({ published } = await listMetadata(directory));
    } catch (cause) {
      throw new LocalCommitUnknownError(localFileLocation(path), cause);
    }

    // A reader can publish and remove the claim before the link call returns.
    // Confirm against the numbered metadata file in that case.
    if (published && published.version >= version) {
      return;
    }
    if (observed && hasErrorCode(error, 'EEXIST')) {
      throw new CommitConflictError();
    }
    throw new LocalCommitUnknownError(localFileLocation(path), error);
  }
}

async function checkMetadataBase(
  latest: LocalMetadata | undefined,
  base: MetadataIdentity | undefined,
): Promise<void> {
  try {
    // A replacement table can have the same numbered metadata file.
    if (
      latest &&
      (!base ||
        !sameMetadataFile(base, await stat(latest.path, { bigint: true })))
    ) {
      throw new MetadataReplacementError();
    }
  } catch (error) {
    if (hasErrorCode(error, 'ENOENT')) {
      throw new CommitConflictError();
    }
    throw error;
  }
}

async function confirmMetadata(
  directory: string,
  version: number,
  path: string,
  staged: StagedMetadata,
  syncFiles: boolean,
): Promise<MetadataIdentity> {
  const finished =
    (await finishClaim(
      directory,
      version,
      staged,
      syncFiles,
    )) ?? (await listMetadata(directory)).published;
  if (finished?.version === version && finished.path !== path) {
    throw new CommitConflictError();
  }
  let observed =
    (finished?.version === version ? finished.identity : undefined) ??
    (await stat(path, { bigint: true }));
  if (!sameMetadataFile(staged.identity, observed)) {
    // Filesystem identity can change between the staged and published paths.
    const input = await fs.open(path, 'r');
    try {
      if (!(await input.readFile()).equals(staged.bytes)) {
        throw new CommitConflictError();
      }
      observed = await input.stat({ bigint: true });
    } finally {
      await input.close();
    }
  }
  if (syncFiles && finished?.identity === undefined) {
    await syncLocalDirectory(directory);
  }
  return observed;
}

type CommitObservation = [LocalMetadata | undefined, MetadataIdentity];

async function observedBase(
  observe: () => Promise<CommitObservation>,
  pending?: Promise<{ value: CommitObservation } | { error: unknown }>,
): Promise<CommitObservation> {
  if (!pending) {
    return observe();
  }
  const result = await pending;
  if ('error' in result) {
    throw result.error;
  }
  return result.value;
}

async function persistStagedFiles(
  staged: Promise<void>,
  persistSnapshot?: () => Promise<void>,
): Promise<PromiseSettledResult<void> | undefined> {
  if (!persistSnapshot) {
    await staged;
    return;
  }
  const [metadata, snapshot] = await Promise.allSettled([
    staged,
    Promise.resolve().then(persistSnapshot),
  ]);
  if (metadata.status === 'rejected') {
    throw metadata.reason;
  }
  return snapshot;
}

export async function commitMetadata(
  directory: string,
  version: number,
  contents: string,
  codec: MetadataCodec,
  metadata: TableMetadata,
  {
    base,
    imports,
    persistSnapshot,
    beforeCommit,
    syncFiles = true,
    signal,
  }: {
    base?: MetadataIdentity | undefined;
    imports?: LocalImports | undefined;
    syncFiles?: boolean;
    persistSnapshot?: (() => Promise<void>) | undefined;
    beforeCommit?: (() => Promise<void>) | undefined;
    signal?: AbortSignal | undefined;
  } = {},
): Promise<{ location: string; identity: MetadataIdentity }> {
  signal?.throwIfAborted();
  const path = metadataPath(directory, version, codec);
  const location = localFileLocation(path);
  const id = randomUuid();
  // The buffered writer publishes directly from its staged link. Recovery can
  // remove the link once this version is visible.
  const copy = syncFiles
    ? undefined
    : join(directory, `.v${version}.${id}.metadata.publish`);
  const temporaryPath = copy ??
    join(directory, ownedName(id) + '.metadata.tmp');
  const bytes = encodeMetadataFile(contents, codec);
  const staged = writeStaged(temporaryPath, bytes, undefined, syncFiles);
  const observe = () =>
    Promise.all([
      latestMetadata(directory), stat(temporaryPath, { bigint: true }),
    ]);
  // Once the private metadata file is staged, check the base while sibling
  // files finish writing.
  const observed =
    !syncFiles && persistSnapshot
      ? staged.then(observe).then(
          (value) => ({ value }),
          (error: unknown) => ({ error }),
        )
      : undefined;
  let removeTemp = true;
  try {
    const snapshot = await persistStagedFiles(staged, persistSnapshot);
    signal?.throwIfAborted();
    if (snapshot?.status === 'rejected') {
      throw snapshot.reason;
    }
    const [latest, expected] = await observedBase(observe, observed);
    if ((latest?.version ?? 0) !== version - 1) {
      throw new CommitConflictError();
    }
    if (beforeCommit) {
      await beforeCommit();
    }
    signal?.throwIfAborted();
    const publish = async () => {
      await checkMetadataBase(latest, base);
      signal?.throwIfAborted();
      await claimMetadata(directory, version, path, temporaryPath, expected);
      // Any opener can finish publication after the claim. Preserve it on an
      // uncertain outcome.
      const removing = copy === undefined
        ? removeFile(temporaryPath) : undefined;
      try {
        const identity = await confirmMetadata(
          directory,
          version,
          path,
          {
            identity: expected, bytes, codec, state: metadata,
            ...(copy && { copy }),
          },
          syncFiles,
        );
        return { location, identity };
      } catch (error) {
        if (error instanceof CommitConflictError) {
          throw error;
        }
        throw new LocalCommitUnknownError(location, error);
      } finally {
        removeTemp = removing !== undefined && !(await removing);
      }
    };
    if (imports?.pending) {
      return await coordinateLocalFiles(directory, 'import', async () => {
        await imports.validate(signal);
        signal?.throwIfAborted();
        return publish();
      });
    }
    return await publish();
  } finally {
    if (removeTemp) {
      await removeFile(temporaryPath);
    }
  }
}
