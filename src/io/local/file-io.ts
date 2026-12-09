import { IcebergError } from '../../errors.js';
/**
 * The built-in local filesystem FileIO.
 *
 * Loading this module also registers fast paths for it: scans open data files
 * once and read byte ranges
 * from the open handle, and local path resolution can skip URL parsing.
 */
import { constants } from 'node:fs';
import fs, { mkdir, open, rm, stat, unlink } from 'node:fs/promises';
import type { FileHandle } from 'node:fs/promises';
import { dirname, parse, resolve } from 'node:path';
import { literalHadoopPath } from '../locations/data-location.js';
import {
  checkedRangeFile,
  deleteIndividualFiles,
  localPathResolvers,
  scanRangeOpeners,
  readWholeFile,
} from '../files/file-io.js';
import { normalizeFileError } from '../files/file-error.js';
import type {
  CoreWritableFileIO,
  FileIO,
  StagedFileWriter,
  WritableFileIO,
} from '../files/file-io.js';
import type { FileVersion } from '../files/file-version.js';
import {
  deleteUnchangedLocalFile,
  getLocalFileVersion,
  listLocalFiles,
} from './listing.js';
import { syncLocalDirectory, writeStaged } from '../../table/local/metadata.js';
import { isMissingFile, localPath, readLocal } from './path.js';

export { consumeLocalMetadata } from './capture.js';
export type { SmallLocalFile } from './capture.js';

async function readLocalRange(
  input: FileHandle,
  location: string,
  offset: bigint,
  length: number,
  signal?: AbortSignal,
): Promise<Buffer> {
  const bytes = Buffer.allocUnsafe(length);
  try {
    for (let filled = 0; filled < length;) {
      signal?.throwIfAborted();
      const { bytesRead } = await input.read(
        bytes,
        filled,
        length - filled,
        offset + BigInt(filled),
      );
      if (!bytesRead) {
        throw new IcebergError(
          'CORRUPT_DATA',
          `Unexpected end of file in ${location}`,
        );
      }
      filled += bytesRead;
    }
    signal?.throwIfAborted();
    return bytes;
  } catch (error) {
    throw normalizeFileError(error);
  }
}

async function readWholeLocalRange(
  input: FileHandle,
  location: string,
  size: number,
  signal?: AbortSignal,
): Promise<Buffer> {
  signal?.throwIfAborted();
  let bytes: Buffer;
  try {
    bytes = await input.readFile(signal ? { signal } : undefined);
  } catch (error) {
    throw normalizeFileError(error);
  }
  signal?.throwIfAborted();
  if (bytes.byteLength !== size) {
    throw new IcebergError(
      'CORRUPT_DATA',
      `Unexpected length for data file ${location}`,
    );
  }
  return bytes;
}

type LocalFileIO = CoreWritableFileIO &
  Required<Pick<WritableFileIO, 'deleteFiles' | 'deletePrefix'>> & {
    getFileVersion(
      location: string,
      signal?: AbortSignal,
    ): Promise<FileVersion | undefined>;
  };

export const localFileIO: LocalFileIO = {
  read: (location, signal) =>
    readLocal(location, (path) => fs.readFile(path, signal && { signal })),
  getFileVersion: getLocalFileVersion,
  size: (location, signal) =>
    readLocal(location, async (path) => {
      signal?.throwIfAborted();
      const { size } = await stat(path, { bigint: true });
      signal?.throwIfAborted();
      return size;
    }),
  readRange(location, offset, length, _expectedSize, signal) {
    if (offset < 0n || !Number.isSafeInteger(length) || length < 0) {
      throw new IcebergError('INVALID_ARGUMENT', 'Invalid local file range');
    }
    return readLocal(location, async (path) => {
      signal?.throwIfAborted();
      const input = await open(path, 'r');
      try {
        return await readLocalRange(input, location, offset, length, signal);
      } finally {
        await input.close();
      }
    });
  },
  ...localWriteMethods(true),
  delete: (location) =>
    unlink(literalHadoopPath(location) ?? localPath(location)),
  deleteFiles(locations, signal) {
    return deleteIndividualFiles(
      locations,
      async (location) => {
        try {
          await this.delete(location);
        } catch (error) {
          if (!isMissingFile(error)) {
            throw error;
          }
        }
      },
      signal,
    );
  },
  async deletePrefix(prefix, signal) {
    signal?.throwIfAborted();
    const path = resolve(literalHadoopPath(prefix) ?? localPath(prefix));
    if (path === parse(path).root) {
      throw new IcebergError(
        'INVALID_OPERATION',
        'Cannot delete a filesystem root',
      );
    }
    await rm(path, { recursive: true, force: true });
  },
  listFiles: listLocalFiles,
  // Deno's stat timestamps can miss changes to files of the same size.
  ...(!process.versions.deno && {
    deleteFileIfUnchanged: deleteUnchangedLocalFile,
  }),
};

export const bufferedLocalFileIO: LocalFileIO = {
  ...localFileIO,
  ...localWriteMethods(false),
};

export function isLocalFileIO(io: FileIO): boolean {
  return io === localFileIO || io === bufferedLocalFileIO;
}

// The fast paths apply only while these methods are the originals. Callers and
// tests can replace them.
const {
  read: localRead,
  readRange: localReadRange,
  size: localSize,
  write: localWrite,
} = localFileIO;
const bufferedLocalWrite = bufferedLocalFileIO.write;

export async function writeMetadataArtifact(
  io: WritableFileIO,
  location: string,
  bytes: Uint8Array,
): Promise<void> {
  const sync = io === localFileIO && io.write === localWrite;
  const buffered =
    io === bufferedLocalFileIO && io.write === bufferedLocalWrite;
  if (sync || buffered) {
    const path = literalHadoopPath(location) ?? localPath(location);
    try {
      await writeLocalFile(path, bytes, sync);
      return;
    } catch (error) {
      if (!isMissingFile(error)) {
        throw error;
      }
    }
  }
  await io.write(location, bytes);
}

async function writeLocalFile(
  path: string,
  bytes: Uint8Array,
  syncFiles: boolean,
  signal?: AbortSignal,
  created?: string,
): Promise<void> {
  await writeStaged(path, bytes, signal, syncFiles);
  if (!syncFiles) {
    return;
  }
  try {
    await syncLocalDirectory(dirname(path), created);
  } catch (error) {
    await unlink(path).catch(() => {});
    throw error;
  }
}

function localWriteMethods(
  syncFiles: boolean,
): Pick<Required<WritableFileIO>, 'write' | 'createWriter'> {
  const write: WritableFileIO['write'] = async (location, bytes, signal) => {
    signal?.throwIfAborted();
    const path = literalHadoopPath(location) ?? localPath(location);
    const created = await mkdir(dirname(path), { recursive: true });
    await writeLocalFile(path, bytes, syncFiles, signal, created);
  };
  return {
    write,
    createWriter(this: WritableFileIO, location, signal) {
      // Preserve adapters that customize the whole-file writer without
      // supplying their own stream.
      return this.write === write
        ? createLocalWriter(location, signal, syncFiles)
        : Promise.resolve(undefined);
    },
  };
}

async function createLocalWriter(
  location: string,
  signal: AbortSignal | undefined,
  syncFiles: boolean,
): Promise<StagedFileWriter> {
  signal?.throwIfAborted();
  const path = literalHadoopPath(location) ?? localPath(location);
  const created = await mkdir(dirname(path), { recursive: true });
  signal?.throwIfAborted();
  const file = await open(path, 'wx');
  let closing: Promise<void> | undefined;
  const close = () => (closing ??= file.close());
  let aborting: Promise<void> | undefined;
  const writer: StagedFileWriter = {
    async append(bytes) {
      for (let offset = 0; offset < bytes.length;) {
        signal?.throwIfAborted();
        const { bytesWritten } = await file.write(
          bytes,
          offset,
          bytes.length - offset,
        );
        if (!bytesWritten) {
          throw new IcebergError(
            'IO_FAILURE',
            `Could not write data to ${location}`,
          );
        }
        offset += bytesWritten;
      }
    },
    async finish() {
      signal?.throwIfAborted();
      if (syncFiles) {
        await file.sync();
      }
      await close();
      if (syncFiles) {
        await syncLocalDirectory(dirname(path), created);
      }
      signal?.throwIfAborted();
    },
    abort() {
      return (aborting ??= close().finally(() => unlink(path)));
    },
  };
  if (signal?.aborted) {
    await writer.abort().catch(() => {});
    signal.throwIfAborted();
  }
  return writer;
}

export function isBuiltInLocalRead(io: FileIO, read: FileIO['read']): boolean {
  return isLocalFileIO(io) && read === localRead;
}

export function readMetadataArtifact(
  io: FileIO,
  location: string,
  size?: bigint,
): Promise<Uint8Array> {
  return readWholeFile(io, location, size);
}

export function isBuiltInLocalRangeRead(io: FileIO): boolean {
  return (
    isLocalFileIO(io) &&
    io.read === localRead &&
    io.readRange === localReadRange &&
    io.size === localSize
  );
}

for (const io of [localFileIO, bufferedLocalFileIO]) {
  localPathResolvers.set(io, (location) =>
    readLocal(location, async (path) => {
      await stat(path);
      return path;
    }),
  );

  scanRangeOpeners.set(
    io,
    async (location, expectedSize, signal) => {
      if (
        io.readRange !== localReadRange ||
        io.size !== localSize ||
        expectedSize > BigInt(Number.MAX_SAFE_INTEGER)
      ) {
        return;
      }
      if (expectedSize < 0n) {
        throw new IcebergError(
          'CORRUPT_DATA',
          `Unexpected length for data file ${location}`,
        );
      }
      signal?.throwIfAborted();
      const input = await readLocal(location, (path) =>
        open(path, constants.O_RDONLY | constants.O_NONBLOCK),
      );
      try {
        const stats = await input.stat({ bigint: true });
        const { size } = stats;
        signal?.throwIfAborted();
        if (size !== expectedSize) {
          throw new IcebergError(
            'CORRUPT_DATA',
            `Unexpected length for data file ${location}`,
          );
        }
        const range = checkedRangeFile(
          location,
          Number(size),
          (offset, length, active) =>
            readLocalRange(input, location, BigInt(offset), length, active),
          signal,
        );
        return {
          ...range,
          read(offset, length, active) {
            return offset === 0 && length === range.size
              ? readWholeLocalRange(input, location, range.size, active)
              : range.read(offset, length, active);
          },
          // Identifies this version of the file, for caches of decoded file
          // contents.
          // Deno's Node-compatible stat timestamps can omit subsecond changes.
          ...(!process.versions.deno &&
            stats.isFile() && {
              fingerprint: `${stats.dev}/${stats.ino}/${size}/${stats.mtimeNs
                }/${stats.ctimeNs}`,
            }),
          close: () => input.close(),
        };
      } catch (error) {
        await input.close();
        throw error;
      }
    },
  );
}
