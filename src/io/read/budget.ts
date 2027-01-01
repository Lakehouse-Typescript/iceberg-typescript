import { IcebergError } from '../../errors.js';
import { checkReadLimit, readLimit } from './limits.js';
import {
  checkedRangeReader, checksRangeSize, fileReadSignal, readBudgets,
} from '../files/file-io.js';
import type { FileIO, RangeFile } from '../files/file-io.js';

interface WaitingRead {
  bytes: number;
  admit(): void;
}

export class ReadBudget {
  private used = 0;
  private readonly waiting: WaitingRead[] = [];

  constructor(readonly limit: number) {}

  async run<T>(
    length: number | bigint,
    signal: AbortSignal | undefined,
    operation: () => Promise<T>,
  ): Promise<T> {
    signal?.throwIfAborted();
    if (
      length < 0 ||
      (typeof length === 'number' && !Number.isSafeInteger(length))
    ) {
      throw new IcebergError('INVALID_ARGUMENT', 'Invalid storage read size');
    }
    checkReadLimit(
      length, this.limit, 'In-flight storage read size', 'bytes',
      'inFlightReadBytes',
    );
    const bytes = Number(length);
    await this.acquire(bytes, signal);
    try {
      signal?.throwIfAborted();
      return await operation();
    } finally {
      this.used -= bytes;
      this.admitWaiting();
      signal?.throwIfAborted();
    }
  }

  private acquire(bytes: number, signal?: AbortSignal): Promise<void> | void {
    if (!this.waiting.length && bytes <= this.limit - this.used) {
      this.used += bytes;
      return;
    }
    const { promise, resolve, reject } = Promise.withResolvers<void>();
    const abort = () => {
      const index = this.waiting.indexOf(request);
      if (index >= 0) {
        this.waiting.splice(index, 1);
        reject(signal?.reason);
        this.admitWaiting();
      }
    };
    const request: WaitingRead = {
      bytes,
      admit() {
        signal?.removeEventListener('abort', abort);
        resolve();
      },
    };
    this.waiting.push(request);
    signal?.addEventListener('abort', abort, { once: true });
    return promise;
  }

  private admitWaiting(): void {
    for (;;) {
      const [request] = this.waiting;
      if (!request || request.bytes > this.limit - this.used) {
        return;
      }
      this.waiting.shift();
      this.used += request.bytes;
      request.admit();
    }
  }
}

export function readBudgetLimit(io: FileIO): number {
  return readBudgets.get(io)?.budget.limit ?? Infinity;
}

export function withReadBudget(io: FileIO, limit?: number): FileIO {
  if (limit === undefined || readBudgets.get(io)?.budget.limit === limit) {
    return io;
  }
  const bytes = readLimit(limit, Infinity, 'inFlightReadBytes');
  const budget = new ReadBudget(bytes);
  const { readRange, size, getFileVersion } = io;
  async function read(
    location: string,
    expectedSize?: bigint,
    signal?: AbortSignal,
  ): Promise<Uint8Array> {
    signal = fileReadSignal(io, signal);
    signal?.throwIfAborted();
    const length = expectedSize ?? await size?.call(io, location, signal);
    if (length === undefined) {
      throw new IcebergError(
        'UNSUPPORTED_FEATURE',
        `In-flight storage read budgeting requires a size for ${location}`,
      );
    }
    return budget.run(length, signal, async () => {
      // An unchecked range could return a prefix of an object that grew.
      const result = readRange && length > 0n && checksRangeSize(io, location)
        ? await readRange.call(io, location, 0n, Number(length), length, signal)
        : await io.read(location, signal);
      if (BigInt(result.byteLength) !== length) {
        throw new IcebergError(
          'CORRUPT_DATA', `Unexpected file length for ${location}`,
        );
      }
      return result;
    });
  }
  const scoped: FileIO = {
    read: (location, signal) => read(location, undefined, signal),
    ...(size && { size: size.bind(io) }),
    ...(getFileVersion && {
      getFileVersion: (location, signal) =>
        getFileVersion.call(io, location, fileReadSignal(io, signal)),
    }),
    ...(readRange && {
      readRange: checkedRangeReader(
        (location, offset, length, expectedSize, requestSignal) => {
          const signal = fileReadSignal(io, requestSignal);
          return budget.run(length, signal, () =>
            readRange.call(io, location, offset, length, expectedSize, signal),
          );
        },
        (location) => checksRangeSize(io, location),
      ),
    }),
  };
  readBudgets.set(scoped, { budget, read });
  return scoped;
}

export function withRangeReadBudget<Bytes extends Uint8Array>(
  file: RangeFile<Bytes>,
  limit?: number,
): RangeFile<Bytes> {
  if (limit === undefined) {
    return file;
  }
  const bytes = readLimit(limit, Infinity, 'inFlightReadBytes');
  const budget = new ReadBudget(bytes);
  return {
    size: file.size,
    read(offset, length, signal) {
      return budget.run(length, signal, () =>
        file.read(offset, length, signal),
      );
    },
  };
}
