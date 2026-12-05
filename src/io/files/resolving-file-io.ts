import { isAbsolute } from 'node:path';
import { withIcebergErrorCode, IcebergError } from '../../errors.js';
import {
  checkedRangeReader,
  checksRangeSize,
  deleteFileBatches,
  deleteIndividualFiles,
  isWritableFileIO,
  scanRangeOpeners,
} from './file-io.js';
import type { FileIO, FileLocations, WritableFileIO } from './file-io.js';

export interface WritableResolvingFileIO extends WritableFileIO {
  deleteFiles(locations: FileLocations, signal?: AbortSignal): Promise<void>;
}

const schemeName = /^[a-z][a-z0-9+.-]*$/i;
const schemePrefix = /^([a-z][a-z0-9+.-]*):/i;
const resolvingDeleteBatchSize = 1_000;

function requireOperation<T>(operation: T | undefined, name: string): T {
  if (operation === undefined) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      `File I/O adapter does not support ${name}`,
    );
  }
  return operation;
}

function resolvingReads(
  delegates: readonly FileIO[],
  adapter: (location: string) => FileIO,
): FileIO {
  const read: FileIO = {
    async read(location, signal) {
      return adapter(location).read(location, signal);
    },
    async readBounded(location, maximumBytes, signal) {
      if (!Number.isSafeInteger(maximumBytes) || maximumBytes < 0) {
        throw new IcebergError(
          'INVALID_ARGUMENT',
          'Maximum read size must be a non-negative safe integer',
        );
      }
      const io = adapter(location);
      if (io.readBounded) {
        return io.readBounded.call(io, location, maximumBytes, signal);
      }
      if (io.size) {
        const size = await io.size.call(io, location, signal);
        if (size > BigInt(maximumBytes)) {
          throw new IcebergError(
            'DATA_SIZE_LIMIT',
            'File exceeds the configured read limit',
          );
        }
      }
      const bytes = await io.read(location, signal);
      if (bytes.byteLength > maximumBytes) {
        throw new IcebergError(
          'DATA_SIZE_LIMIT',
          'File exceeds the configured read limit',
        );
      }
      return bytes;
    },
  };
  if (delegates.every((io) => io.getFileVersion)) {
    read.getFileVersion = async (location, signal) => {
      const io = adapter(location);
      return requireOperation(io.getFileVersion, 'file versions').call(
        io,
        location,
        signal,
      );
    };
  }
  if (delegates.every((io) => io.readRange)) {
    read.readRange = checkedRangeReader(
      async (location, ...range) => {
        const io = adapter(location);
        return requireOperation(io.readRange, 'range reads').call(
          io,
          location,
          ...range,
        );
      },
      (location) => checksRangeSize(adapter(location), location),
    );
  }
  if (delegates.every((io) => io.size)) {
    read.size = async (location, signal) => {
      const io = adapter(location);
      return requireOperation(io.size, 'file sizes').call(io, location, signal);
    };
  }
  if (delegates.every((io) => io.listFiles)) {
    read.listFiles = async function* (directory, signal) {
      const io = adapter(directory);
      yield* requireOperation(io.listFiles, 'directory listings').call(
        io,
        directory,
        signal,
      );
    };
  }
  return read;
}

function resolvingWrites(
  read: FileIO,
  delegates: readonly WritableFileIO[],
  adapter: (location: string) => FileIO,
): WritableResolvingFileIO {
  function writer(location: string): WritableFileIO {
    const io = adapter(location);
    if (!isWritableFileIO(io)) {
      throw new IcebergError(
        'UNSUPPORTED_FEATURE',
        'File I/O adapter is read-only',
      );
    }
    return io;
  }

  const writable: WritableResolvingFileIO = {
    ...read,
    async write(location, bytes, signal) {
      await writer(location).write(location, bytes, signal);
    },
    async createWriter(location, signal) {
      return writer(location).createWriter?.(location, signal);
    },
    async delete(location) {
      await writer(location).delete(location);
    },
    deleteFiles(locations, signal) {
      return deleteFileBatches(
        locations,
        resolvingDeleteBatchSize,
        async (batch) => {
          const byAdapter = new Map<WritableFileIO, string[]>();
          for (const location of batch) {
            const io = writer(location);
            const files = byAdapter.get(io);
            if (files) {
              files.push(location);
            } else {
              byAdapter.set(io, [location]);
            }
          }
          const results = await Promise.allSettled(
            [...byAdapter].map(async ([io, files]) => {
              if (io.deleteFiles) {
                await io.deleteFiles(files, signal);
              } else {
                await deleteIndividualFiles(
                  files,
                  (location) => io.delete(location),
                  signal,
                );
              }
            }),
          );
          const errors: unknown[] = [];
          for (const result of results) {
            if (result.status === 'rejected') {
              errors.push(result.reason);
            }
          }
          if (errors.length) {
            throw withIcebergErrorCode(
              new AggregateError(
                errors,
                'One or more File I/O adapters could not delete files',
              ),
              'FILE_DELETE_INCOMPLETE',
            );
          }
        },
        signal,
      );
    },
  };
  if (delegates.some((io) => io.deletePrefix)) {
    writable.deletePrefix = async (prefix, signal) => {
      const io = writer(prefix);
      await requireOperation(io.deletePrefix, 'prefix deletes').call(
        io,
        prefix,
        signal,
      );
    };
  }
  if (delegates.some((io) => io.deleteFileIfUnchanged)) {
    writable.deleteFileIfUnchanged = async (file, signal) => {
      const io = writer(file.path);
      return requireOperation(
        io.deleteFileIfUnchanged,
        'conditional deletes',
      ).call(io, file, signal);
    };
  }
  return writable;
}

export function createResolvingFileIO(
  adapters: Readonly<Record<string, WritableFileIO>>,
): WritableResolvingFileIO;
export function createResolvingFileIO(
  adapters: Readonly<Record<string, FileIO>>,
): FileIO;
export function createResolvingFileIO(
  adapters: Readonly<Record<string, FileIO>>,
): FileIO {
  const byScheme = new Map<string, FileIO>();
  for (const [name, io] of Object.entries(adapters)) {
    const scheme = name.toLowerCase();
    if (!schemeName.test(name) || byScheme.has(scheme)) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        `Invalid or duplicate File I/O scheme ${name}`,
      );
    }
    if (typeof io.read !== 'function') {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        `Invalid File I/O adapter for ${name}`,
      );
    }
    byScheme.set(scheme, io);
  }
  if (!byScheme.size) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'At least one File I/O scheme is required',
    );
  }
  const delegates = [...new Set(byScheme.values())];

  function adapter(location: string): FileIO {
    const scheme = isAbsolute(location)
      ? 'file'
      : schemePrefix.exec(location)?.[1]?.toLowerCase();
    if (scheme === undefined) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        'File I/O locations require a URI scheme or an absolute local path',
      );
    }
    const io = byScheme.get(scheme);
    if (!io) {
      throw new IcebergError(
        'UNSUPPORTED_FEATURE',
        `No File I/O adapter for scheme ${scheme}`,
      );
    }
    return io;
  }

  const read = resolvingReads(delegates, adapter);
  const routed = delegates.every(isWritableFileIO)
    ? resolvingWrites(read, delegates, adapter)
    : read;
  if (delegates.some((io) => scanRangeOpeners.has(io))) {
    scanRangeOpeners.set(routed, async (location, size, signal) =>
      scanRangeOpeners.get(adapter(location))?.(location, size, signal),
    );
  }
  return routed;
}
