import { IcebergError } from '../errors.js';
import { bytesPerKibibyte } from '../units/bytes.js';
function copyLzoMatch(
  output: Buffer,
  written: number,
  distance: number,
  length: number,
): void {
  const start = written - distance;
  let copied = Math.min(distance, length);
  output.copy(output, written, start, start + copied);
  // A match can repeat bytes it has just produced.
  while (copied < length) {
    const count = Math.min(copied, length - copied);
    output.copy(output, written + copied, written, written + count);
    copied += count;
  }
}

function reserveLzoOutput(
  output: Buffer,
  written: number,
  count: number,
  limit: number,
): Buffer {
  const needed = written + count;
  if (needed > limit) {
    throw new IcebergError(
      'DATA_SIZE_LIMIT',
      'LZO block exceeds its decoded size limit',
    );
  }
  if (needed <= output.length) {
    return output;
  }
  const next = Buffer.allocUnsafe(
    Math.min(
      limit,
      Math.max(needed, bytesPerKibibyte, output.length * 2),
    ),
  );
  output.copy(next, 0, 0, written);
  return next;
}

export function lzoBlock(
  input: Buffer,
  limit: number,
): Buffer {
  let cursor = 0;
  let written = 0;
  let output: Buffer = Buffer.alloc(0);

  const readByte = (): number => {
    const value = input[cursor++];
    if (value === undefined) {
      throw new IcebergError('CORRUPT_DATA', 'Truncated LZO block');
    }
    return value;
  };

  const readLength = (value: number, base: number): number => {
    if (value !== 0) {
      return value;
    }
    let length = base;
    for (;;) {
      const byte = readByte();
      if (byte !== 0) {
        return length + byte;
      }
      length += 255;
      if (length > limit - written) {
        throw new IcebergError(
          'DATA_SIZE_LIMIT',
          'LZO block exceeds its decoded size limit',
        );
      }
    }
  };

  const copyLiterals = (count: number): void => {
    if (count > input.length - cursor) {
      throw new IcebergError('CORRUPT_DATA', 'Truncated LZO literals');
    }
    output = reserveLzoOutput(output, written, count, limit);
    input.copy(output, written, cursor, cursor + count);
    cursor += count;
    written += count;
  };

  if (!input.length) {
    throw new IcebergError('CORRUPT_DATA', 'Truncated LZO block');
  }
  while (cursor < input.length) {
    const blockStart = written;
    let state = 0;
    const first = input.readUInt8(cursor);
    if (first > 17) {
      cursor++;
      const literals = first - 17;
      copyLiterals(literals);
      state = Math.min(literals, 4);
    }

    for (;;) {
      const token = readByte();
      if (token < 16 && state === 0) {
        copyLiterals(3 + readLength(token, 15));
        state = 4;
        continue;
      }

      let length: number;
      let distance: number;
      if (token < 16) {
        length = state === 4 ? 3 : 2;
        distance = (readByte() << 2) + (token >>> 2) + (state === 4 ? 2049 : 1);
        state = token & 3;
      } else if (token < 32) {
        length = 2 + readLength(token & 7, 7);
        const operand = readByte() | (readByte() << 8);
        const offset = ((token & 8) << 11) + (operand >>> 2);
        if (offset === 0 && length !== 3) {
          throw new IcebergError('CORRUPT_DATA', 'Invalid LZO end marker');
        }
        if (offset === 0) {
          break;
        }
        distance = 16384 + offset;
        state = operand & 3;
      } else if (token < 64) {
        length = 2 + readLength(token & 31, 31);
        const operand = readByte() | (readByte() << 8);
        distance = (operand >>> 2) + 1;
        state = operand & 3;
      } else {
        length = (token >>> 5) + 1;
        distance = (readByte() << 3) + ((token >>> 2) & 7) + 1;
        state = token & 3;
      }

      if (distance > written - blockStart) {
        throw new IcebergError('CORRUPT_DATA', 'Invalid LZO match distance');
      }
      output = reserveLzoOutput(output, written, length, limit);
      copyLzoMatch(output, written, distance, length);
      written += length;
      copyLiterals(state);
    }
  }
  return output.subarray(0, written);
}

function isLzoDecodeError(error: unknown): error is IcebergError {
  return error instanceof IcebergError &&
    (error.icebergCode === 'CORRUPT_DATA' ||
      error.icebergCode === 'DATA_SIZE_LIMIT');
}

export function decodeParquetLzo(input: Uint8Array, length: number): Buffer {
  const bytes = Buffer.from(input.buffer, input.byteOffset, input.byteLength);
  if (!bytes.length && length === 0) {
    return Buffer.alloc(0);
  }
  if (length === 0 && bytes.length === 4 && bytes.readUInt32BE(0) === 0) {
    return Buffer.alloc(0);
  }
  let rawError: IcebergError | undefined;
  try {
    const decoded = lzoBlock(bytes, length);
    if (decoded.length === length) {
      return decoded;
    }
  } catch (error) {
    if (!isLzoDecodeError(error)) {
      throw error;
    }
    rawError = error;
  }
  const framed = decodeHadoopLzoFrames(bytes, length);
  if (framed) {
    return framed;
  }
  if (rawError) {
    throw rawError;
  }
  throw new IcebergError(
    'CORRUPT_DATA',
    `LZO block decoded fewer than ${length} bytes`,
  );
}

function decodeHadoopLzoFrames(
  input: Buffer,
  expectedLength: number,
): Buffer | undefined {
  const blocks: Buffer[] = [];
  let offset = 0;
  let decodedLength = 0;
  while (offset < input.length) {
    if (
      input.length - offset === 4 &&
      input.readUInt32BE(offset) === 0 &&
      decodedLength === expectedLength
    ) {
      offset += 4;
      break;
    }
    if (input.length - offset < 8) {
      return;
    }
    const blockLength = input.readUInt32BE(offset);
    offset += 4;
    if (!blockLength || blockLength > expectedLength - decodedLength) {
      return;
    }
    let compressedLength = 0;
    const compressedChunks: Buffer[] = [];
    let decodedBlock: Buffer | undefined;
    while (offset < input.length) {
      if (input.length - offset < 4) {
        return;
      }
      const chunkLength = input.readUInt32BE(offset);
      offset += 4;
      if (!chunkLength || chunkLength > input.length - offset) {
        return;
      }
      compressedChunks.push(input.subarray(offset, offset + chunkLength));
      compressedLength += chunkLength;
      offset += chunkLength;
      try {
        const compressed = Buffer.concat(compressedChunks, compressedLength);
        const candidate = lzoBlock(compressed, blockLength);
        if (candidate.length === blockLength) {
          decodedBlock = candidate;
          break;
        }
      } catch (error) {
        if (!isLzoDecodeError(error)) {
          throw error;
        }
      }
    }
    if (!decodedBlock) {
      return;
    }
    blocks.push(decodedBlock);
    decodedLength += blockLength;
  }
  if (decodedLength !== expectedLength) {
    return;
  }
  return Buffer.concat(blocks, expectedLength);
}
