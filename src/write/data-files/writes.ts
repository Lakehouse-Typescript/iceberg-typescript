import { requiredValue } from '../../required-value.js';
import type { ContentFileDescriptor } from '../../manifests/index.js';
import type { WritableFileIO } from '../../io/files/file-io.js';
import type { PreparedAppend } from '../types.js';
import { bytesPerMebibyte } from '../../units/bytes.js';

export const maxPendingLocalWriteBytes = 16 * bytesPerMebibyte;

/**
 * Writes a sequence of encoded data files and records the ones that succeed, in
 * order.
 *
 * With `overlap` , a local write can run while the next file is encoded. Up to
 * two writes stay in flight,
 * or four for pipelined appends, which also cap the bytes in flight. Files
 * larger than that cap are
 * written synchronously after earlier writes finish.
 */
export class DataFileWrites {
  readonly files: ContentFileDescriptor[] = [];
  private readonly pending: {
    file: ContentFileDescriptor;
    bytes: number;
    outcome: Promise<{ error: unknown } | undefined>;
  }[] = [];
  private pendingBytes = 0;

  constructor(
    private readonly io: WritableFileIO,
    private readonly signal: AbortSignal | undefined,
    private readonly overlap: boolean,
    private readonly pipelineCommit: boolean,
  ) {}

  get hasPending(): boolean {
    return this.pending.length > 0;
  }

  async write(file: ContentFileDescriptor, bytes: Uint8Array): Promise<void> {
    if (this.overlap && bytes.byteLength <= maxPendingLocalWriteBytes) {
      // Cap bytes in flight while encoding the next file.
      while (
        this.pipelineCommit &&
        this.pendingBytes + bytes.byteLength > maxPendingLocalWriteBytes
      ) {
        await this.finishNext();
      }
      const outcome = this.io.write(file.path, bytes).then(
        () => undefined,
        (error: unknown) => ({ error }),
      );
      this.pending.push({ file, bytes: bytes.byteLength, outcome });
      this.pendingBytes += bytes.byteLength;
      if (this.pending.length >= (this.pipelineCommit ? 4 : 2)) {
        await this.finishNext();
      }
    } else {
      if (this.pending.length) {
        await this.drain();
      }
      await this.io.write(file.path, bytes, this.signal);
      this.files.push(file);
    }
  }

  async drain(): Promise<void> {
    while (this.pending.length) {
      await this.finishNext();
    }
  }

  /**
   * Returns the written files. When a pipelined commit has a single file still
   * being written, it is returned
   * at once with a function that waits for its write, so the caller can prepare
   * the commit meanwhile.
   */
  async finish(): Promise<Pick<PreparedAppend, 'files' | 'waitForFinalWrite'>> {
    const write = this.pending[0];
    if (
      write &&
      this.pipelineCommit &&
      this.files.length === 0 &&
      this.pending.length === 1
    ) {
      return {
        files: [write.file],
        waitForFinalWrite: () => DataFileWrites.settled(write),
      };
    }
    if (this.pending.length) {
      await this.drain();
    }
    return { files: this.files };
  }

  /**
   * After a failure, waits for writes in flight and returns the files that were
   * written.
   */
  async abandon(): Promise<ContentFileDescriptor[]> {
    while (this.pending.length) {
      await this.finishNext().catch(() => {});
    }
    return this.files;
  }

  private async finishNext(): Promise<void> {
    const write = requiredValue(
      this.pending.shift(),
      "finishNext lookup result",
    );
    this.pendingBytes -= write.bytes;
    await DataFileWrites.settled(write);
    this.files.push(write.file);
  }

  private static async settled(write: {
    outcome: Promise<{ error: unknown } | undefined>;
  }): Promise<void> {
    const failure = await write.outcome;
    if (failure) {
      throw failure.error;
    }
  }
}
