import { maxZstdBlockSize, zstdMagic, ZstdBlockType }
  from '../../compression/zstd-format.js';
import { IcebergError } from '../../errors.js';
import { parquetBloomHash as xxh64 } from '../../parquet/bloom-hash.js';
import { corruptZstd, ZstdInput } from './bits.js';
import { ZstdBlocks, ZstdHistory } from './block.js';
import { bytesPerMebibyte } from '../../units/bytes.js';

const skippableMagic = 0x184d_2a50;
const maxWindowSize = 32 * bytesPerMebibyte;

function contentSize(input: ZstdInput, width: number): bigint | undefined {
  if (width === 0) {
    return;
  }
  if (width === 8) {
    const bytes = input.take(width);
    return new DataView(bytes.buffer, bytes.byteOffset, width)
      .getBigUint64(0, true);
  }
  return BigInt(input.read(width) + (width === 2 ? 256 : 0));
}

function frameHeader(input: ZstdInput, limit: number) {
  const flags = input.read(1);
  if (flags & 8) {
    corruptZstd('Invalid Zstandard frame flags');
  }
  const singleSegment = (flags & 32) !== 0;
  const checksum = (flags & 4) !== 0;
  const window = singleSegment ? 0 : input.read(1);
  const dictionaryFlag = flags & 3;
  const dictionaryWidth = dictionaryFlag === 3 ? 4 : dictionaryFlag;
  if (input.read(dictionaryWidth) !== 0) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      'External Zstandard dictionaries are unavailable',
    );
  }

  const sizeFlag = flags >>> 6;
  const sizeWidth = sizeFlag === 0 ? Number(singleSegment) : 1 << sizeFlag;
  const size = contentSize(input, sizeWidth);
  if (size !== undefined && size > BigInt(limit)) {
    throw new IcebergError(
      'DATA_SIZE_LIMIT',
      'Zstandard output exceeds its size limit',
    );
  }
  const windowBase = 2 ** (10 + (window >>> 3));
  const windowSize = singleSegment
    ? Number(size)
    : windowBase + (windowBase / 8) * (window & 7);
  if (windowSize > maxWindowSize) {
    throw new IcebergError(
      'DATA_SIZE_LIMIT',
      'Zstandard window exceeds its size limit',
    );
  }
  return {
    size: size === undefined ? undefined : Number(size),
    window: windowSize,
    checksum,
  };
}

function readFrame(input: ZstdInput, limit: number): Uint8Array<ArrayBuffer> {
  const header = frameHeader(input, limit);
  const history = new ZstdHistory(header.size ?? limit, header.window);
  const decoder = new ZstdBlocks();
  const blockLimit = Math.min(header.window, maxZstdBlockSize);
  let last = false;
  while (!last) {
    const block = input.read(3);
    last = (block & 1) !== 0;
    const type = (block >>> 1) & 3;
    const size = block >>> 3;
    if (type === ZstdBlockType.Reserved || size > blockLimit) {
      corruptZstd('Invalid Zstandard block');
    }
    history.startBlock(blockLimit);
    if (type === ZstdBlockType.Raw) {
      history.append(input.take(size));
    } else if (type === ZstdBlockType.RunLength) {
      history.run(input.read(1), size);
    } else {
      decoder.read(input.take(size), blockLimit, history);
    }
  }

  const frame = history.finish();
  if (header.size !== undefined && frame.length !== header.size) {
    corruptZstd('Invalid Zstandard frame content size');
  }
  if (
    header.checksum &&
    input.read(4) !== Number(xxh64(frame) & 0xffff_ffffn)
  ) {
    corruptZstd('Invalid Zstandard content checksum');
  }
  return frame;
}

export function decompressZstd(bytes: Uint8Array, limit: number): Buffer {
  if (!Number.isSafeInteger(limit) || limit < 0) {
    throw new IcebergError('INVALID_ARGUMENT', 'Invalid Zstandard size limit');
  }
  if (bytes.length === 0) {
    corruptZstd('Empty Zstandard input');
  }
  const input = new ZstdInput(bytes);
  let length = 0;
  const chunks: Uint8Array<ArrayBuffer>[] = [];
  while (input.remaining > 0) {
    const magic = input.read(4);
    if (magic >= skippableMagic && magic <= skippableMagic + 15) {
      input.take(input.read(4));
      continue;
    }
    if (magic !== zstdMagic) {
      corruptZstd('Invalid Zstandard frame');
    }
    const frame = readFrame(input, limit - length);
    length += frame.length;
    if (frame.length > 0) {
      chunks.push(frame);
    }
  }
  const [chunk] = chunks;
  return chunks.length === 1 && chunk
    ? Buffer.from(chunk.buffer, chunk.byteOffset, chunk.byteLength)
    : Buffer.concat(chunks, length);
}
