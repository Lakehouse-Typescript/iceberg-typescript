import { requiredValue } from '../required-value.js';
import { IcebergError } from '../errors.js';
import {
  openRangeFile, readWholeFile, type BufferRangeFile, type FileIO,
} from '../io/files/file-io.js';
import {
  createFileKey, encodeFileKey, openBlock, parseFileKey,
  sealBlock, type EncryptionWriter, type FileKey,
} from './keys.js';
import { cipherOverhead } from './framing.js';
import { bytesPerMebibyte } from '../units/bytes.js';

const streamMagic = Buffer.from('AGS1');
const headerSize = 8;
const javaBlockSize = bytesPerMebibyte;

function trustedLength(
  key: FileKey,
  location: string,
  listed?: bigint,
): bigint {
  if (key.length !== null && listed !== undefined && key.length !== listed) {
    throw new IcebergError(
      'CORRUPT_DATA',
      `Conflicting encrypted file lengths for ${location}`,
    );
  }
  const size = key.length ?? listed;
  if (size === undefined || size < BigInt(headerSize + cipherOverhead)) {
    throw new IcebergError(
      'CORRUPT_DATA',
      `Missing or invalid trusted encrypted file length for ${location}`,
    );
  }
  return size;
}

function streamLayout(header: Buffer, size: number, path: string) {
  if (
    header.length !== headerSize ||
    !header.subarray(0, streamMagic.length).equals(streamMagic)
  ) {
    throw new IcebergError(
      'CORRUPT_DATA',
      `Invalid AES-GCM stream header for ${path}`,
    );
  }
  const blockSize = header.readUInt32LE(streamMagic.length);
  if (blockSize === 0) {
    throw new IcebergError(
      'CORRUPT_DATA',
      `Invalid AES-GCM block size for ${path}`,
    );
  }
  const ciphertextBlockSize = blockSize + cipherOverhead;
  const ciphertextSize = size - headerSize;
  const lastSize = ciphertextSize % ciphertextBlockSize;
  const fullBlocks = Math.floor(ciphertextSize / ciphertextBlockSize);
  const blocks = fullBlocks + (lastSize === 0 ? 0 : 1);
  if (
    blocks < 1 ||
    blocks > 0x100000000 ||
    (lastSize !== 0 && lastSize < cipherOverhead) ||
    (fullBlocks !== 0 && lastSize === cipherOverhead)
  ) {
    throw new IcebergError(
      'CORRUPT_DATA',
      `Invalid AES-GCM stream length for ${path}`,
    );
  }
  return {
    blockSize,
    ciphertextBlockSize,
    blocks,
    size: ciphertextSize - blocks * cipherOverhead,
  };
}

function blockAAD(prefix: Uint8Array, index: number): Buffer {
  const aad = Buffer.alloc(prefix.length + 4);
  aad.set(prefix);
  aad.writeUInt32LE(index, prefix.length);
  return aad;
}

/**
 * Writes the same authenticated block stream to either a staged writer or a
 * whole-file sink.
 */
export class AesGcmFileWriter {
  private readonly key: FileKey;
  private started = false;
  private blocks = 0;
  private ciphertextLength = 0n;
  private pending: Buffer | undefined;
  private pendingLength = 0;

  constructor(writer: EncryptionWriter) {
    this.key = createFileKey(writer);
  }

  get bufferedByteLength(): bigint {
    return BigInt(this.pending?.length ?? 0);
  }

  remainingLength(addedPlaintext: bigint): bigint {
    const plain = BigInt(this.pendingLength) + addedPlaintext;
    const blockSize = BigInt(javaBlockSize);
    const blocks = (plain + blockSize - 1n) / blockSize;
    const finalBlocks = !this.blocks && blocks === 0n ? 1n : blocks;
    return (
      BigInt(this.started ? 0 : headerSize) +
      plain +
      finalBlocks * BigInt(cipherOverhead)
    );
  }

  *append(chunks: readonly Uint8Array[]): Generator<Buffer, void, unknown> {
    if (!this.started) {
      const header = Buffer.allocUnsafe(headerSize);
      streamMagic.copy(header);
      header.writeUInt32LE(javaBlockSize, streamMagic.length);
      this.started = true;
      this.ciphertextLength = BigInt(header.length);
      yield header;
    }
    for (const chunk of chunks) {
      let offset = 0;
      if (this.pending) {
        offset = Math.min(javaBlockSize - this.pendingLength, chunk.length);
        this.pending.set(chunk.subarray(0, offset), this.pendingLength);
        this.pendingLength += offset;
        if (this.pendingLength === javaBlockSize) {
          const bytes = this.seal(this.pending);
          this.pending = undefined;
          this.pendingLength = 0;
          yield bytes;
        }
      }
      for (; offset + javaBlockSize <= chunk.length; offset += javaBlockSize) {
        yield this.seal(chunk.subarray(offset, offset + javaBlockSize));
      }
      if (offset < chunk.length) {
        this.pending = Buffer.allocUnsafe(javaBlockSize);
        this.pending.set(chunk.subarray(offset));
        this.pendingLength = chunk.length - offset;
      }
    }
  }

  finish(): { bytes: Buffer | undefined; keyMetadata: Buffer } {
    if (!this.started) {
      throw new IcebergError(
        'INVALID_OPERATION',
        'Cannot finish an unopened AES-GCM stream',
      );
    }
    let bytes: Buffer<ArrayBufferLike> | undefined;
    if (this.pending) {
      bytes = this.seal(this.pending.subarray(0, this.pendingLength));
    } else if (this.blocks === 0) {
      bytes = this.seal(Buffer.alloc(0));
    } else {
      bytes = undefined;
    }
    this.pending = undefined;
    this.pendingLength = 0;
    return {
      bytes,
      keyMetadata: encodeFileKey({
        ...this.key,
        length: this.ciphertextLength,
      }),
    };
  }

  private seal(plain: Uint8Array): Buffer {
    const bytes = sealBlock(
      plain,
      this.key.key,
      blockAAD(this.key.aad, this.blocks),
    );
    this.blocks++;
    this.ciphertextLength += BigInt(bytes.length);
    return bytes;
  }
}

export function sealFile(
  plaintext: Uint8Array,
  writer?: EncryptionWriter,
): { bytes: Uint8Array; keyMetadata: Buffer | null } {
  if (!writer) {
    return { bytes: plaintext, keyMetadata: null };
  }
  const stream = new AesGcmFileWriter(writer);
  const bytes = Buffer.allocUnsafe(
    Number(stream.remainingLength(BigInt(plaintext.length))),
  );
  let offset = 0;
  for (const block of stream.append([plaintext])) {
    block.copy(bytes, offset);
    offset += block.length;
  }
  const { bytes: tail, keyMetadata } = stream.finish();
  tail?.copy(bytes, offset);
  return { bytes, keyMetadata };
}

export async function readEncrypted(
  io: FileIO,
  path: string,
  keyBytes: Uint8Array,
  listed?: bigint,
  signal?: AbortSignal,
): Promise<Buffer> {
  const key = parseFileKey(keyBytes);
  const length = trustedLength(key, path, listed);
  const ciphertext = await readWholeFile(io, path, length, signal);
  if (BigInt(ciphertext.length) !== length) {
    throw new IcebergError(
      'CORRUPT_DATA',
      `Unexpected encrypted file length for ${path}`,
    );
  }
  const bytes = Buffer.from(
    ciphertext.buffer,
    ciphertext.byteOffset,
    ciphertext.byteLength,
  );
  const layout = streamLayout(
    bytes.subarray(0, headerSize),
    bytes.length,
    path,
  );
  const plaintext = Buffer.allocUnsafe(layout.size);
  for (let index = 0; index < layout.blocks; index++) {
    const offset = headerSize + index * layout.ciphertextBlockSize;
    const block = bytes.subarray(offset, offset + layout.ciphertextBlockSize);
    plaintext.set(
      openBlock(block, key.key, blockAAD(key.aad, index), path),
      index * layout.blockSize,
    );
  }
  return plaintext;
}

export async function openEncryptedRange(
  io: FileIO,
  path: string,
  keyBytes: Uint8Array,
  listed: bigint,
  signal?: AbortSignal,
): Promise<BufferRangeFile | undefined> {
  if (!io.readRange) {
    return;
  }
  const key = parseFileKey(keyBytes);
  const file = await openRangeFile(
    io, path, trustedLength(key, path, listed), signal,
  );
  if (!file) {
    return;
  }
  const layout = streamLayout(
    await file.read(0, headerSize, signal), file.size, path,
  );
  const blocks = new Map<
    number,
    { bytes?: Buffer; pending: Map<AbortSignal | undefined, Promise<Buffer>> }
  >();
  const load = (
    index: number,
    signal?: AbortSignal,
  ): Promise<Buffer> | Buffer => {
    let cached = blocks.get(index);
    if (!cached) {
      cached = { pending: new Map<AbortSignal | undefined, Promise<Buffer>>() };
      const first = blocks.keys().next();
      if (blocks.size === 2) {
        blocks.delete(requiredValue(first.value, "load first.value value"));
      }
      blocks.set(index, cached);
    }
    if (cached.bytes) {
      return cached.bytes;
    }
    const pending = cached.pending.get(signal);
    if (pending) {
      return pending;
    }
    // An in-flight block belongs to its caller's cancellation scope.
    const block = cached;
    const offset = headerSize + index * layout.ciphertextBlockSize;
    const read = file
      .read(
        offset,
        Math.min(layout.ciphertextBlockSize, file.size - offset),
        signal,
      )
      .then((bytes) => {
        const decoded = openBlock(
          bytes,
          key.key,
          blockAAD(key.aad, index),
          path,
        );
        block.bytes = decoded;
        return decoded;
      })
      .finally(() => block.pending.delete(signal));
    block.pending.set(signal, read);
    return read;
  };
  // An empty stream has an authentication tag but no readable plaintext bytes.
  if (!io.size || layout.size === 0) {
    await load(layout.blocks - 1);
  }
  return {
    size: layout.size,
    async read(offset, length, signal) {
      signal?.throwIfAborted();
      if (
        !Number.isSafeInteger(offset) ||
        !Number.isSafeInteger(length) ||
        offset < 0 ||
        length < 0 ||
        length > layout.size - offset
      ) {
        throw new IcebergError(
          'INVALID_ARGUMENT',
          `Invalid decrypted byte range in ${path}`,
        );
      }
      if (length === 0) {
        return Buffer.alloc(0);
      }
      const output = Buffer.allocUnsafe(length);
      for (let written = 0; written < length;) {
        const position = offset + written;
        const block = await load(
          Math.floor(position / layout.blockSize),
          signal,
        );
        signal?.throwIfAborted();
        const start = position % layout.blockSize;
        const count = Math.min(block.length - start, length - written);
        block.copy(output, written, start, start + count);
        written += count;
      }
      return output;
    },
  };
}
