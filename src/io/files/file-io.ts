import { IcebergError, withIcebergErrorCode } from '../../errors.js';
import type { IcebergErrorCode } from '../../errors.js';
import type { ReadBudget } from '../read/budget.js';

const individualDeleteBatchSize = 32;

export function storageHttpErrorCode(status: number): IcebergErrorCode {
  switch (status) {
    case 401:
      return 'AUTHENTICATION_FAILED';
    case 403:
      return 'ACCESS_DENIED';
    case 404:
      return 'FILE_NOT_FOUND';
    case 408:
    case 504:
      return 'TIMEOUT';
    case 409:
    case 412:
      return 'FILE_PRECONDITION_FAILED';
    case 429:
      return 'THROTTLED';
    case 503:
      return 'SERVICE_UNAVAILABLE';
    default:
      return 'IO_FAILURE';
  }
}

const verifiesRangeSize = Symbol('verifiesRangeSize');

type RangeReader = ((
  location: string,
  offset: bigint,
  length: number,
  expectedSize?: bigint,
  signal?: AbortSignal,
) => Promise<Uint8Array>) & {
  [verifiesRangeSize]?: (location: string) => boolean;
};

export interface ListedFile {
  path: string;
  lastModifiedMs: number;
  /** Storage version for conditional deletion. */
  version?: string;
}

export interface FileIO {
  read(location: string, signal?: AbortSignal): Promise<Uint8Array>;
  /** Reads exactly length bytes at offset or rejects. */
  readRange?: RangeReader;
  size?(location: string, signal?: AbortSignal): Promise<bigint>;
  listFiles?(
    directory: string,
    signal?: AbortSignal,
  ): AsyncIterable<ListedFile, unknown, unknown>;
}

export interface WritableFileIO extends FileIO {
  /**
   * Creates an immutable file. A failure must leave an existing file untouched.
   */
  write(
    location: string,
    bytes: Uint8Array,
    signal?: AbortSignal,
  ): Promise<void>;
  /**
   * Opens an exclusive staged write, or returns undefined to use a whole-file
   * write at this location.
   */
  createWriter?(
    location: string,
    signal?: AbortSignal,
  ): Promise<StagedFileWriter | undefined>;
  delete(location: string): Promise<void>;
  deleteFiles?(locations: FileLocations, signal?: AbortSignal): Promise<void>;
  deletePrefix?(prefix: string, signal?: AbortSignal): Promise<void>;
  /** Returns false when the listed version is missing or has changed. */
  deleteFileIfUnchanged?(
    file: ListedFile,
    signal?: AbortSignal,
  ): Promise<boolean>;
}

export async function cleanupFiles(
  io: WritableFileIO,
  locations: string[],
): Promise<void> {
  await Promise.allSettled(
    locations.map(async (location) => io.delete(location)),
  );
}

export type FileLocations =
  Iterable<string, unknown, unknown> | AsyncIterable<string, unknown, unknown>;
export type CoreWritableFileIO = Required<
  Omit<WritableFileIO, 'deleteFiles' | 'deletePrefix' | 'deleteFileIfUnchanged'>
> & Pick<WritableFileIO, 'deleteFileIfUnchanged'>;

export interface StagedFileWriter {
  /** Appends the next chunk. Calls to append and finish are sequential. */
  append(bytes: Uint8Array): Promise<void>;
  /** Completes the file so it can be safely referenced by a snapshot. */
  finish(): Promise<void>;
  /**
   * Idempotently releases staging resources and deletes any confirmed file
   * owned by this write before publication.
   */
  abort(): Promise<void>;
}

export function isWritableFileIO(io: FileIO): io is WritableFileIO {
  return (
    'write' in io &&
    typeof io.write === 'function' &&
    'delete' in io &&
    typeof io.delete === 'function'
  );
}

/** Attempt every batch and preserve the delegate's failures for the caller. */
export async function deleteFileBatches(
  locations: FileLocations,
  batchSize: number,
  remove: (batch: readonly string[]) => Promise<void>,
  signal?: AbortSignal,
): Promise<void> {
  const errors: unknown[] = [];
  let batch: string[] = [];
  const flush = async (): Promise<void> => {
    signal?.throwIfAborted();
    const files = batch;
    batch = [];
    try {
      await remove(files);
    } catch (error) {
      errors.push(error);
    }
    signal?.throwIfAborted();
  };
  signal?.throwIfAborted();
  for await (const location of locations) {
    signal?.throwIfAborted();
    batch.push(location);
    if (batch.length === batchSize) {
      await flush();
    }
  }
  if (batch.length) {
    await flush();
  }
  if (errors.length) {
    throw withIcebergErrorCode(
      new AggregateError(errors, 'File deletion failed'),
      'FILE_DELETE_INCOMPLETE',
    );
  }
}

export function deleteIndividualFiles(
  locations: FileLocations,
  remove: (location: string) => Promise<void>,
  signal?: AbortSignal,
): Promise<void> {
  return deleteFileBatches(
    locations,
    individualDeleteBatchSize,
    async (files) => {
      const results = await Promise.allSettled(
        files.map(async (path) => remove(path)),
      );
      const errors: unknown[] = [];
      for (const result of results) {
        if (result.status === 'rejected') {
          errors.push(result.reason);
        }
      }
      if (errors.length) {
        throw withIcebergErrorCode(
          new AggregateError(errors, 'One or more files could not be deleted'),
          'FILE_DELETE_INCOMPLETE',
        );
      }
    },
    signal,
  );
}

export interface RangeFile<Bytes extends Uint8Array = Uint8Array> {
  readonly size: number;
  read(offset: number, length: number, signal?: AbortSignal): Promise<Bytes>;
}

export type BufferRangeFile = RangeFile<Buffer>;

export function bufferRangeFile(file: RangeFile): BufferRangeFile {
  return {
    size: file.size,
    async read(...range) {
      const bytes = await file.read(...range);
      return Buffer.isBuffer(bytes)
        ? bytes
        : Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength);
    },
  };
}

export interface ScanRangeFile extends BufferRangeFile {
  readonly fingerprint?: string;
  close(): void | Promise<void>;
}

export const scanRangeOpeners = new WeakMap<
  FileIO,
  (
    path: string,
    size: bigint,
    signal?: AbortSignal,
  ) => Promise<ScanRangeFile | undefined>
>();
export const localPathResolvers = new WeakMap<
  FileIO,
  (location: string) => Promise<string>
>();

export const observedSources = new WeakMap<FileIO, FileIO>();

export function checkedRangeReader(
  read: RangeReader,
  applies: (location: string) => boolean = () => true,
): RangeReader {
  return Object.assign(read, { [verifiesRangeSize]: applies });
}

export function checksRangeSize(io: FileIO, location: string): boolean {
  return io.readRange?.[verifiesRangeSize]?.(location) === true;
}

export function contentRangeSize(
  header: unknown,
  offset: bigint,
  end: bigint,
): bigint | undefined {
  if (typeof header !== 'string') {
    return;
  }
  const found = /^bytes (\d+)-(\d+)\/(\d+)$/.exec(header);
  if (!found) {
    return;
  }
  const [, first, last, size] = found;
  if (
    first === undefined ||
    last === undefined ||
    size === undefined ||
    BigInt(first) !== offset ||
    BigInt(last) !== end
  ) {
    return;
  }
  const total = BigInt(size);
  if (total > end) {
    return total;
  }
}

export function combineReadSignals(
  first?: AbortSignal,
  second?: AbortSignal,
): AbortSignal | undefined {
  return first && second && first !== second
    ? AbortSignal.any([first, second])
    : (first ?? second);
}

export function cancellableReadIterator<T, Result>(
  signal: AbortSignal | undefined,
  open: (signal: AbortSignal) => AsyncGenerator<T, Result, unknown>,
): AsyncGenerator<T, Result, unknown> {
  const controller = new AbortController();
  const iterator = open(
    signal ? AbortSignal.any([signal, controller.signal]) : controller.signal,
  );
  const close = iterator.return.bind(iterator);
  const fail = iterator.throw.bind(iterator);
  // Stop pending reads before the generator waits for cleanup.
  iterator.return = (value: Result | PromiseLike<Result>) => {
    controller.abort();
    return close(value);
  };
  iterator.throw = (error: unknown) => {
    controller.abort(error);
    return fail(error);
  };
  return iterator;
}

export function deferredRead<
  T,
  Result,
  Options extends { signal?: AbortSignal | undefined },
>(
  options: Options,
  open: (settings: Options) => Promise<AsyncGenerator<T, Result, unknown>>,
  cancel = true,
): AsyncGenerator<T, Result, unknown> {
  const settings = { ...options };
  if (!cancel) {
    return (async function* () {
      return yield* await open(settings);
    })();
  }
  return cancellableReadIterator(settings.signal, async function* (signal) {
    signal.throwIfAborted();
    return yield* await open({ ...settings, signal });
  });
}

interface FileReadScope {
  signal: AbortSignal;
  root: FileIO;
  parent: FileIO;
  reader: FileIO['read'];
  run<T>(
    requestSignal: AbortSignal | undefined,
    operation: (signal: AbortSignal) => T | Promise<T>,
  ): Promise<T>;
}

const readScopes = new WeakMap<FileIO, FileReadScope>();
type WholeFileReader = (
  location: string,
  expectedSize?: bigint,
  signal?: AbortSignal,
) => Promise<Uint8Array>;
export const readBudgets = new WeakMap<
  FileIO, { budget: ReadBudget; read: WholeFileReader }
>();

export function readWholeFile(
  io: FileIO,
  location: string,
  expectedSize?: bigint,
  signal?: AbortSignal,
): Promise<Uint8Array> {
  const scoped = readBudgets.get(io);
  if (scoped) {
    return scoped.read(location, expectedSize, signal);
  }
  return signal ? io.read(location, signal) : io.read(location);
}

export function fileReadSignal(
  io: FileIO,
  signal?: AbortSignal,
): AbortSignal | undefined {
  let scope = readScopes.get(io);
  while (scope && scope.reader === io.read) {
    signal = combineReadSignals(scope.signal, signal);
    io = scope.parent;
    scope = readScopes.get(io);
  }
  return signal;
}

export function readSignalSource(io: FileIO): FileIO {
  return readScopes.get(io)?.root ?? observedSources.get(io) ?? io;
}

export function yieldToIO(): Promise<void> {
  return typeof setImmediate === 'function'
    ? new Promise<void>((resolve) => { setImmediate(resolve); })
    : Promise.resolve();
}

export function readWithScope<T>(
  io: FileIO,
  operation: (source: FileIO, signal?: AbortSignal) => Promise<T> | undefined,
  signal?: AbortSignal,
): Promise<T | undefined> | undefined {
  const scope = readScopes.get(io);
  if (!scope || scope.reader !== io.read) {
    return operation(io, signal);
  }
  return scope.run(signal, (active) =>
    readWithScope(scope.parent, operation, active),
  );
}

export function withReadSignal(io: FileIO, signal?: AbortSignal): FileIO {
  if (!signal) {
    return io;
  }
  const read = async <T>(
    requestSignal: AbortSignal | undefined,
    operation: (signal: AbortSignal) => T | Promise<T>,
  ): Promise<T> => {
    const active =
      requestSignal && requestSignal !== signal
        ? AbortSignal.any([signal, requestSignal])
        : signal;
    active.throwIfAborted();
    try {
      return await operation(active);
    } finally {
      active.throwIfAborted();
    }
  };
  const { size, readRange } = io;
  const scoped: FileIO = {
    read: (location, requestSignal) =>
      read(requestSignal, (active) => io.read(location, active)),
    ...(size && {
      size: (location: string, requestSignal?: AbortSignal) =>
        read(requestSignal, (active) => size.call(io, location, active)),
    }),
    ...(readRange && {
      readRange: checkedRangeReader(
        (location, offset, length, expectedSize, requestSignal) =>
          read(requestSignal, (active) =>
            readRange.call(io, location, offset, length, expectedSize, active),
          ),
        (location) => readRange[verifiesRangeSize]?.(location) === true,
      ),
    }),
  };
  readScopes.set(scoped, {
    signal,
    root: readSignalSource(io),
    parent: io,
    reader: scoped.read,
    run: read,
  });
  const budget = readBudgets.get(io);
  if (budget) {
    readBudgets.set(scoped, {
      budget: budget.budget,
      read: (location, expectedSize, requestSignal) =>
        read(requestSignal, (active) =>
          budget.read(location, expectedSize, active),
        ),
    });
  }
  const open = scanRangeOpeners.get(io);
  if (open) {
    scanRangeOpeners.set(scoped, (path, size, requestSignal) =>
      open(path, size, combineReadSignals(signal, requestSignal)),
    );
  }
  return scoped;
}

export async function openRangeFile(
  io: FileIO,
  path: string,
  size: bigint,
  signal?: AbortSignal,
): Promise<BufferRangeFile | undefined> {
  if (!io.readRange || size > BigInt(Number.MAX_SAFE_INTEGER)) {
    return;
  }
  const checkWhileReading = size > 0n && checksRangeSize(io, path);
  if (
    size < 0n ||
    (!checkWhileReading && io.size && (await io.size(path, signal)) !== size)
  ) {
    throw new IcebergError(
      'CORRUPT_DATA',
      `Unexpected length for data file ${path}`,
    );
  }
  const read = io.readRange.bind(io);
  return checkedRangeFile(path, Number(size), (offset, count, signal) => {
    if (signal) {
      return read(
        path,
        BigInt(offset),
        count,
        checkWhileReading ? size : undefined,
        signal,
      );
    }
    if (checkWhileReading) {
      return read(path, BigInt(offset), count, size);
    }
    return read(path, BigInt(offset), count);
  });
}

export function checkedRangeFile(
  path: string,
  length: number,
  read: (
    offset: number,
    count: number,
    signal?: AbortSignal,
  ) => Promise<Uint8Array>,
  scope?: AbortSignal,
): BufferRangeFile {
  return {
    size: length,
    async read(offset, count, signal) {
      const active = combineReadSignals(scope, signal);
      active?.throwIfAborted();
      if (
        !Number.isSafeInteger(offset) ||
        !Number.isSafeInteger(count) ||
        offset < 0 ||
        count < 0 ||
        count > length - offset
      ) {
        throw new IcebergError(
          'INVALID_ARGUMENT',
          `Invalid byte range in ${path}`,
        );
      }
      if (count === 0) {
        return Buffer.alloc(0);
      }
      const bytes = await read(offset, count, active);
      active?.throwIfAborted();
      if (bytes.byteLength !== count) {
        throw new IcebergError(
          'INVALID_RESPONSE',
          `Unexpected byte count from ${path} at ${offset}`,
        );
      }
      return Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength);
    },
  };
}

export function withRangeReadSignal(
  file: BufferRangeFile,
  signal?: AbortSignal,
): BufferRangeFile {
  if (!signal) {
    return file;
  }
  return {
    size: file.size,
    async read(offset, length, requestSignal) {
      const active = combineReadSignals(signal, requestSignal) ?? signal;
      active.throwIfAborted();
      try {
        return await file.read(offset, length, active);
      } finally {
        active.throwIfAborted();
      }
    },
  };
}
