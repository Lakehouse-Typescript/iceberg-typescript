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

export function lzoBlock(input: Buffer, limit: number): Buffer {
  let cursor = 0;
  let written = 0;
  let output = Buffer.alloc(0);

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

  const reserve = (count: number): void => {
    const needed = written + count;
    if (needed > limit) {
      throw new IcebergError(
        'DATA_SIZE_LIMIT',
        'LZO block exceeds its decoded size limit',
      );
    }
    if (needed <= output.length) {
      return;
    }
    const next = Buffer.allocUnsafe(
      Math.min(
        limit,
        Math.max(needed, bytesPerKibibyte, output.length * 2),
      ),
    );
    output.copy(next, 0, 0, written);
    output = next;
  };

  const copyLiterals = (count: number): void => {
    if (count > input.length - cursor) {
      throw new IcebergError('CORRUPT_DATA', 'Truncated LZO literals');
    }
    reserve(count);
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
      reserve(length);
      copyLzoMatch(output, written, distance, length);
      written += length;
      copyLiterals(state);
    }
  }
  return output.subarray(0, written);
}
