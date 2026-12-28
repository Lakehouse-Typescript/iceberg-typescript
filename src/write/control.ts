import type { LocalImports } from '../table/local/imports.js';
import { awaitWithSignal } from '../runtime/abort.js';
import { isImmediateRow } from './rows/input.js';
import { IcebergError, withIcebergErrorCode } from '../errors.js';
import type { ConstraintFunctionResolver } from './constraint-validation.js';
import {
  checkedRangeReader,
  checksRangeSize,
  combineReadSignals,
  localPathResolvers,
  scanRangeOpeners,
  withReadSignal,
} from '../io/files/file-io.js';
import type { WritableFileIO } from '../io/files/file-io.js';
import type { OrcKeyOptions } from '../orc/read/encryption.js';
import type { TransformResolver } from '../partition/runtime-transform.js';
import type { WriteTimingReporter } from './timing.js';
export type {
  WriteTiming, WriteTimingReporter, WriteTimingStage,
} from './timing.js';

export type WriteProgress = {
  readonly filesWritten: number;
  readonly bytesWritten: bigint;
} & (
  | { readonly phase: 'file'; readonly path: string }
  | { readonly phase: 'commit' }
);

export interface WriteOptions {
  signal?: AbortSignal | undefined;
  onProgress?: (progress: WriteProgress) => void | Promise<void>;
}

export interface BranchCommitOptions {
  branch?: string | undefined;
  /** Number of retries after a known commit conflict. */
  retries?: number;
}

export interface SnapshotWriteOptions extends WriteOptions {
  /** Observe elapsed time for write stages independently of publication. */
  onTiming?: WriteTimingReporter | undefined;
  engineName?: string | undefined;
  engineVersion?: string | undefined;
  snapshotSummary?: Readonly<Record<string, string>> | undefined;
  constraintFunctions?: ConstraintFunctionResolver | undefined;
  orc?: OrcKeyOptions;
  transformResolver?: TransformResolver | undefined;
}

export type SnapshotEngineSummary = Readonly<
  Partial<Record<'engine-name' | 'engine-version', string>>
>;

export function writeInput<T>(
  rows: Iterable<T, unknown, unknown> | AsyncIterable<T, unknown, unknown>,
  signal?: AbortSignal,
): Iterable<T, unknown, unknown> | AsyncIterable<T, unknown, unknown> {
  return signal ? abortableInput(rows, signal) : rows;
}

type InputResult<T> =
  IteratorResult<T, unknown> | Promise<IteratorResult<T, unknown>>;
interface InputIterator<T> {
  next(): InputResult<T>;
  return?(): InputResult<T>;
}

// Plain iterator results and rows cannot block. Keep the await boundary, but
// only race potentially pending values against the signal.
function inputValue<T>(value: T, signal: AbortSignal) {
  return isImmediateRow(value) ? value : awaitWithSignal(value, signal);
}

async function* abortableInput<T>(
  rows: Iterable<T, unknown, unknown> | AsyncIterable<T, unknown, unknown>,
  signal: AbortSignal,
): AsyncGenerator<T, void, unknown> {
  signal.throwIfAborted();
  const source: Partial<
    AsyncIterable<T, unknown, unknown> & Iterable<T, unknown, unknown>
  > = rows;
  const iterator: InputIterator<T> | undefined =
    source[Symbol.asyncIterator]?.() ?? source[Symbol.iterator]?.();
  if (!iterator) {
    throw new IcebergError('INVALID_ARGUMENT', 'Expected iterable rows');
  }
  let done = false;
  try {
    for (;;) {
      signal.throwIfAborted();
      const result = await inputValue(iterator.next(), signal);
      signal.throwIfAborted();
      if (result.done) {
        done = true;
        return;
      }
      const row = await inputValue(result.value, signal);
      signal.throwIfAborted();
      yield row;
    }
  } finally {
    const finish = iterator.return;
    if (!done && finish) {
      const close = Promise.resolve().then(() => finish.call(iterator));
      if (signal.aborted) {
        void close.catch(() => {});
      } else {
        await awaitWithSignal(close, signal);
      }
    }
  }
}

export class WriteControl {
  imports?: LocalImports;
  readonly signal: AbortSignal | undefined;
  readonly onTiming: WriteTimingReporter | undefined;
  readonly snapshotEngine: SnapshotEngineSummary | undefined;
  readonly snapshotSummary: Readonly<Record<string, string>> | undefined;
  readonly constraintFunctions: ConstraintFunctionResolver | undefined;
  readonly orc: OrcKeyOptions | undefined;
  readonly transformResolver: TransformResolver | undefined;
  private readonly onProgress: WriteOptions['onProgress'];
  private filesWritten = 0;
  private bytesWritten = 0n;
  private readonly preparationErrors = new Set<unknown>();

  constructor(options: SnapshotWriteOptions) {
    this.signal = options.signal;
    this.onTiming = options.onTiming;
    this.onProgress = options.onProgress;
    this.constraintFunctions = options.constraintFunctions;
    this.orc = options.orc;
    this.transformResolver = options.transformResolver;
    const summary = options.snapshotSummary;
    let snapshotSummary: Readonly<Record<string, string>> | undefined;
    if (summary !== undefined) {
      if (summary === null || typeof summary !== 'object' ||
        Array.isArray(summary)) {
        throw withIcebergErrorCode(
          new TypeError('snapshotSummary must be a string map'),
          'INVALID_ARGUMENT',
        );
      }
      const entries = Object.entries(summary);
      if (entries.some(([, value]) => typeof value !== 'string')) {
        throw withIcebergErrorCode(
          new TypeError('snapshotSummary values must be strings'),
          'INVALID_ARGUMENT',
        );
      }
      snapshotSummary = Object.freeze(Object.fromEntries(entries));
    }
    this.snapshotSummary = snapshotSummary;
    const { engineName, engineVersion } = options;
    if (engineName !== undefined && typeof engineName !== 'string') {
      throw withIcebergErrorCode(
        new TypeError('engineName must be a string'),
        'INVALID_ARGUMENT',
      );
    }
    if (engineVersion !== undefined && typeof engineVersion !== 'string') {
      throw withIcebergErrorCode(
        new TypeError('engineVersion must be a string'),
        'INVALID_ARGUMENT',
      );
    }
    if (engineName !== undefined || engineVersion !== undefined) {
      this.snapshotEngine = {
        ...(engineName !== undefined && { 'engine-name': engineName }),
        ...(engineVersion !== undefined && { 'engine-version': engineVersion }),
      };
    }
  }

  failedBeforeCommit(error: unknown): boolean {
    return (
      this.preparationErrors.has(error) ||
      (!!this.signal?.aborted && Object.is(this.signal.reason, error))
    );
  }

  async preparing<T>(work: () => Promise<T>): Promise<T> {
    try {
      return await work();
    } catch (error) {
      this.preparationErrors.add(error);
      throw error;
    }
  }

  committing(): Promise<void> {
    return this.preparing(async () => {
      this.signal?.throwIfAborted();
      if (this.onProgress) {
        await awaitWithSignal(
          this.onProgress({
            phase: 'commit',
            filesWritten: this.filesWritten,
            bytesWritten: this.bytesWritten,
          }),
          this.signal,
        );
      }
      this.signal?.throwIfAborted();
    });
  }

  private async wroteFile(
    path: string,
    bytes: bigint,
    signal?: AbortSignal,
  ): Promise<void> {
    this.filesWritten++;
    this.bytesWritten += bytes;
    await this.preparing(async () => {
      if (this.onProgress) {
        await awaitWithSignal(
          this.onProgress({
            phase: 'file',
            path,
            filesWritten: this.filesWritten,
            bytesWritten: this.bytesWritten,
          }),
          signal,
        );
      }
      signal?.throwIfAborted();
    });
  }

  fileIO(io: WritableFileIO): WritableFileIO {
    if (!this.signal && !this.onProgress) {
      return io;
    }
    const read = withReadSignal(io, this.signal);
    const scoped: WritableFileIO = {
      read: read.read.bind(read),
      ...(read.size && { size: read.size.bind(read) }),
      ...(read.readRange && {
        readRange: checkedRangeReader(read.readRange.bind(read), (path) =>
          checksRangeSize(read, path),
        ),
      }),
      delete: io.delete.bind(io),
      write: async (path, bytes, signal) => {
        const active = combineReadSignals(this.signal, signal);
        active?.throwIfAborted();
        try {
          await io.write(path, bytes, active);
        } catch (error) {
          active?.throwIfAborted();
          throw error;
        }
        try {
          await this.wroteFile(path, BigInt(bytes.byteLength), active);
        } catch (error) {
          await io.delete(path).catch(() => {});
          throw error;
        }
      },
    };
    const { createWriter } = io;
    if (createWriter) {
      scoped.createWriter = async (path, signal) => {
        const active = combineReadSignals(this.signal, signal);
        const writer = await createWriter.call(io, path, active);
        if (!writer) {
          return;
        }
        let size = 0n;
        return {
          async append(bytes) {
            await writer.append(bytes);
            size += BigInt(bytes.length);
          },
          finish: async () => {
            await writer.finish();
            await this.wroteFile(path, size, active);
          },
          abort: () => writer.abort(),
        };
      };
    }
    const open = scanRangeOpeners.get(read);
    if (open) {
      scanRangeOpeners.set(scoped, open);
    }
    const resolvePath = localPathResolvers.get(io);
    if (resolvePath) {
      localPathResolvers.set(scoped, resolvePath);
    }
    return scoped;
  }
}
