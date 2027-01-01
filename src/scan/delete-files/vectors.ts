import { requiredValue } from '../../required-value.js';
import { openVectorPuffin, puffinVectorBlob }
  from '../../deletes/puffin-vector.js';
import { openPuffin, type PuffinFile } from '../../puffin/index.js';
import { defaultPuffinBytes, puffinMagic } from '../../puffin/format.js';
import { isBuiltInLocalRangeRead } from '../../io/local/file-io.js';
import { LocalReadCache } from '../../io/local/read-cache.js';
import type { DeletionVector } from '../../deletes/deletion-vector.js';
import { resolveMetadataPath } from '../../metadata/location.js';
import { v4VectorDataLocations } from '../../manifests/v4/types.js';
import type { ContentFileDescriptor } from '../../manifests/index.js';
import type { FileIO, ScanRangeFile } from '../../io/files/file-io.js';
import {
  scanRangeOpeners,
  readSignalSource,
  withReadSignal,
  openRangeFile,
} from '../../io/files/file-io.js';
import { IcebergError } from '../../errors.js';
import { checkReadLimit, readLimit } from '../../io/read/limits.js';
import { readBudgetLimit } from '../../io/read/budget.js';
import { sameFileKeyMetadata } from '../../encryption/key-metadata.js';
import { prefersRangeReadAhead } from '../planning/options.js';
import { bytesPerKibibyteBigInt, bytesPerMebibyte } from '../../units/bytes.js';

const puffinPrefetchBytes = 64n * bytesPerKibibyteBigInt;
// Account for decoded Roaring containers as well as their encoded payloads.
const cachedVectors = new LocalReadCache<{
  vector: DeletionVector;
  encodedSize: number;
}>(2 * bytesPerMebibyte, ({ encodedSize }) => 256 + encodedSize * 24);

interface SharedPuffin {
  readonly bytes: Buffer;
  readonly fingerprint: string | undefined;
  footer?: Promise<PuffinFile>;
}

type SharedPuffinRead = (
  file: ContentFileDescriptor,
) => Promise<SharedPuffin | undefined> | undefined;

function isSmallPuffin(file: ContentFileDescriptor): boolean {
  return (
    file.format === 'PUFFIN' &&
    !file.colocated &&
    file.keyMetadata == null &&
    file.fileSize > 0n &&
    file.fileSize <= puffinPrefetchBytes
  );
}

/**
 * Shares a validated read within one scan when several blobs occupy the
 * same small Puffin file.
 */
export function sharedPuffinReads(
  io: FileIO,
  tasks: readonly { deletes: readonly { file: ContentFileDescriptor }[] }[],
): SharedPuffinRead | undefined {
  const open = isBuiltInLocalRangeRead(readSignalSource(io))
    ? scanRangeOpeners.get(io) : undefined;
  if (!open && !io.readRange) {
    return;
  }
  const remoteBytes = BigInt(
    Math.min(Number(puffinPrefetchBytes), readBudgetLimit(io)),
  );
  const canShare = (file: ContentFileDescriptor): boolean =>
    isSmallPuffin(file) &&
    (!!open ||
      (file.fileSize <= remoteBytes && prefersRangeReadAhead(io, file.path)));
  const planned = new Map<
    string,
    { size: bigint; offset: bigint; shared: boolean }
  >();
  let hasSharedFile = false;
  for (const task of tasks) {
    for (const { file } of task.deletes) {
      const offset = file.contentOffset;
      if (offset == null || !canShare(file)) {
        continue;
      }
      const previous = planned.get(file.path);
      if (!previous) {
        planned.set(file.path, { size: file.fileSize, offset, shared: false });
      } else if (
        previous.size === file.fileSize &&
        previous.offset !== offset
      ) {
        previous.shared = true;
        hasSharedFile = true;
      }
    }
  }
  if (!hasSharedFile) {
    return;
  }
  const files = new Map<string, Promise<SharedPuffin | undefined>>();
  const read = async (
    file: ContentFileDescriptor,
  ): Promise<SharedPuffin | undefined> => {
    if (!open) {
      const range = await openRangeFile(io, file.path, file.fileSize);
      if (range) {
        return checkPuffinHeader(
          file, await range.read(0, range.size), undefined,
        );
      }
      return;
    }
    const range = await open(file.path, file.fileSize);
    if (!range) {
      return;
    }
    try {
      const bytes = await range.read(0, range.size);
      return checkPuffinHeader(file, bytes, range.fingerprint);
    } finally {
      await range.close();
    }
  };
  return (file) => {
    const { path, fileSize } = file;
    const group = planned.get(path);
    if (!group?.shared || group.size !== fileSize || !canShare(file)) {
      return;
    }
    const cached = files.get(path);
    if (cached) {
      files.delete(path);
      files.set(path, cached);
      return cached;
    }
    if (files.size === 8) {
      const oldest = files.keys().next();
      files.delete(requiredValue(
        oldest.value,
        "sharedPuffinReads oldest.value value",
      ));
    }
    const opened = read(file);
    files.set(path, opened);
    return opened;
  };
}

function checkPuffinHeader(
  file: ContentFileDescriptor,
  bytes: Buffer,
  fingerprint: string | undefined,
): SharedPuffin {
  if (!bytes.subarray(0, 4).equals(puffinMagic)) {
    throw new IcebergError('CORRUPT_DATA', `Invalid Puffin file ${file.path}`);
  }
  return { bytes, fingerprint };
}

interface ColocatedPuffinReader {
  tableLocation: string | undefined;
  shared(file: ContentFileDescriptor): boolean;
  open(file: ContentFileDescriptor): Promise<PuffinFile>;
}

export function colocatedPuffinReader(
  io: FileIO,
  tableLocation: string | undefined,
  puffinBlobBytes: number,
  puffinFooterBytes?: number,
  tasks: readonly {
    deletes: readonly { file: ContentFileDescriptor }[];
  }[] = [],
): ColocatedPuffinReader {
  // A large Puffin can contain many vectors. Read its footer once per scan,
  // using range reads so its data region does not need to be buffered.
  const sharedPaths = new Set<string>();
  if (io.readRange) {
    const offsets = new Map<string, bigint>();
    for (const task of tasks) {
      for (const { file } of task.deletes) {
        const offset = file.contentOffset;
        if (file.format !== 'PUFFIN' || file.colocated || offset == null) {
          continue;
        }
        const previous = offsets.get(file.path);
        if (previous !== undefined && previous !== offset) {
          sharedPaths.add(file.path);
        } else if (previous === undefined) {
          offsets.set(file.path, offset);
        }
      }
    }
  }
  const files = new Map<
    string, { file: ContentFileDescriptor; puffin: Promise<PuffinFile> }
  >();
  const open = (file: ContentFileDescriptor): Promise<PuffinFile> => {
    const previous = files.get(file.path);
    if (
      previous && previous.file.fileSize === file.fileSize &&
      sameFileKeyMetadata(previous.file.keyMetadata, file.keyMetadata)
    ) {
      files.delete(file.path);
      files.set(file.path, previous);
      return previous.puffin;
    }
    const puffin = openVectorPuffin(io, file, {
      readLimits: {
        puffinBlobBytes,
        ...(puffinFooterBytes !== undefined && { puffinFooterBytes }),
      },
    });
    if (files.size === 8 && !previous) {
      const oldest = files.keys().next();
      files.delete(requiredValue(oldest.value, "open oldest.value value"));
    }
    files.set(file.path, { file, puffin });
    return puffin;
  };
  return { tableLocation, shared: (file) => sharedPaths.has(file.path), open };
}

function matchesVectorTarget(
  file: ContentFileDescriptor,
  reference: string,
  reader: ColocatedPuffinReader | undefined,
): boolean {
  const stored = v4VectorDataLocations.get(file);
  if (stored !== undefined) {
    return reference === stored;
  }
  if (reference === file.referencedDataFile) {
    return true;
  }
  const location = reader?.tableLocation;
  return location !== undefined &&
    resolveMetadataPath(location, reference) === file.referencedDataFile;
}

async function readValidatedVector(
  io: FileIO,
  file: ContentFileDescriptor,
  stored: SharedPuffin | undefined,
  local: ScanRangeFile | undefined,
  limit: number,
  readColocated: ColocatedPuffinReader | undefined,
  footerLimit: number,
): Promise<DeletionVector> {
  const options = {
    readLimits: { puffinBlobBytes: limit, puffinFooterBytes: footerLimit },
  };
  let opened: Promise<PuffinFile>;
  if (stored) {
    opened = stored.footer ??= openPuffin(stored.bytes, options);
  } else if (local) {
    opened = openPuffin(local, options);
  } else if (readColocated && (file.colocated || readColocated.shared(file))) {
    opened = readColocated.open(file);
  } else {
    opened = openVectorPuffin(io, file, options);
  }
  return readPuffinVector(await opened, file, readColocated);
}

function readPuffinVector(
  puffin: PuffinFile,
  file: ContentFileDescriptor,
  readColocated?: ColocatedPuffinReader,
): Promise<DeletionVector> {
  const { index, reference } = puffinVectorBlob(puffin, file);
  if (!matchesVectorTarget(file, reference, readColocated)) {
    throw new IcebergError(
      'CORRUPT_DATA',
      `Deletion vector references a different data file: ${file.path}`,
    );
  }
  return puffin.readDeletionVector(index);
}

function checkedVectorRange(
  file: ContentFileDescriptor,
  limit: number,
): { offset: bigint; size: bigint } {
  const offset = file.contentOffset;
  const size = file.contentSize;
  if (
    offset == null ||
    size == null ||
    offset < 4n ||
    size <= 0n ||
    offset + size > BigInt(Number.MAX_SAFE_INTEGER)
  ) {
    throw new IcebergError(
      'CORRUPT_DATA',
      `Invalid deletion vector range in ${file.path}`,
    );
  }
  checkReadLimit(
    size, limit, 'Puffin deletion vector size', 'bytes', 'puffinBlobBytes',
  );
  if ((!file.colocated || file.fileSize !== 0n) &&
    offset + size > file.fileSize) {
    throw new IcebergError(
      'CORRUPT_DATA',
      `Invalid deletion vector range in ${file.path}`,
    );
  }
  return { offset, size };
}

export async function readVector(
  io: FileIO,
  file: ContentFileDescriptor,
  shared?: SharedPuffinRead,
  limit = defaultPuffinBytes,
  readColocated?: ColocatedPuffinReader,
  puffinFooterBytes?: number,
): Promise<DeletionVector> {
  const { offset, size } = checkedVectorRange(file, limit);
  const footerLimit = readLimit(
    puffinFooterBytes, defaultPuffinBytes, 'puffinFooterBytes',
  );
  const pending = shared?.(file);
  const stored = pending && (await pending);
  const open = file.keyMetadata == null && !file.colocated &&
    !readColocated?.shared(file)
    ? scanRangeOpeners.get(io) : undefined;
  const local =
    !stored && open ? await open(file.path, file.fileSize) : undefined;
  const fingerprint = stored?.fingerprint ?? local?.fingerprint;
  const key =
    fingerprint === undefined
      ? undefined
      : JSON.stringify([
          file.path,
          fingerprint,
          offset.toString(),
          size.toString(),
          file.recordCount.toString(),
          file.referencedDataFile,
          v4VectorDataLocations.get(file),
          readColocated?.tableLocation,
          footerLimit,
        ]);
  let vector: DeletionVector;
  try {
    const cached = key === undefined ? undefined : cachedVectors.get(key);
    if (cached) {
      return cached.vector;
    }
    vector = await readValidatedVector(
      io, file, stored, local, limit, readColocated, footerLimit,
    );
  } finally {
    if (local) {
      await local.close();
    }
  }
  if (key !== undefined) {
    cachedVectors.set(key, { vector, encodedSize: Number(size) });
  }
  return vector;
}

/** Keep one local handle and parsed footer alive for a group of vectors. */
export async function readVectorGroup<
  T extends { file: ContentFileDescriptor },
>(
  io: FileIO,
  group: readonly T[],
  signal: AbortSignal | undefined,
  consume: (entry: T, vector: DeletionVector) => void,
): Promise<void> {
  const entry = group[0];
  if (!entry) {
    return;
  }
  signal?.throwIfAborted();
  const source = withReadSignal(io, signal);
  const first = entry.file;
  if (group.length === 1) {
    consume(entry, await readVector(source, first));
    return;
  }
  checkedVectorRange(first, defaultPuffinBytes);
  const open = first.keyMetadata == null && !first.colocated
    ? scanRangeOpeners.get(source) : undefined;
  const local = await open?.(first.path, first.fileSize, signal);
  try {
    const puffin = local
      ? await openPuffin(local, { signal })
      : await openVectorPuffin(source, first, { signal });
    for (const item of group) {
      signal?.throwIfAborted();
      const { file } = item;
      if (
        file.path !== first.path || file.fileSize !== first.fileSize ||
        !sameFileKeyMetadata(first.keyMetadata, file.keyMetadata)
      ) {
        consume(item, await readVector(source, file));
        continue;
      }
      checkedVectorRange(file, defaultPuffinBytes);
      consume(item, await readPuffinVector(puffin, file));
    }
  } finally {
    await local?.close();
  }
}

export function splitDeletionVectors(
  io: FileIO,
  shared?: SharedPuffinRead,
  blobLimit = defaultPuffinBytes,
  readColocated?: ColocatedPuffinReader,
  puffinFooterBytes?: number,
): (file: ContentFileDescriptor) => Promise<DeletionVector> {
  const cached = new Map<
    string,
    { file: ContentFileDescriptor; vector: Promise<DeletionVector> }
  >();
  const limit = 8;
  return (file) => {
    const key = JSON.stringify([
      file.path,
      file.contentOffset?.toString(),
      file.contentSize?.toString(),
    ]);
    const entry = cached.get(key);
    const target = v4VectorDataLocations.get(file);
    cached.delete(key);
    if (
      entry &&
      entry.file.fileSize === file.fileSize &&
      entry.file.recordCount === file.recordCount &&
      entry.file.referencedDataFile === file.referencedDataFile &&
      v4VectorDataLocations.get(entry.file) === target &&
      sameFileKeyMetadata(
        entry.file.keyMetadata, file.keyMetadata,
      )
    ) {
      cached.set(key, entry);
      return entry.vector;
    }
    const vector = readVector(
      io, file, shared, blobLimit, readColocated, puffinFooterBytes,
    );
    if (cached.size === limit) {
      const oldest = cached.keys().next();
      cached.delete(requiredValue(
        oldest.value,
        "splitDeletionVectors oldest.value value",
      ));
    }
    cached.set(key, { file, vector });
    return vector;
  };
}
