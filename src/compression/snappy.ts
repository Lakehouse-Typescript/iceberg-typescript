import { IcebergError } from '../errors.js';

export function decompressSnappy(
  input: Uint8Array,
  expectedSize: number,
): Uint8Array {
  return decodeSnappy(input, expectedSize, true);
}

export function decompressSnappyBounded(
  input: Uint8Array,
  maxOutputLength: number,
): Uint8Array {
  return decodeSnappy(input, maxOutputLength, false);
}

function readSnappySize(input: Uint8Array): { cursor: number; size: number } {
  let cursor = 0;
  let size = 0;
  for (let shift = 0; ; shift += 7) {
    const byte = input[cursor++];
    if (byte === undefined || shift >= 35 || (shift === 28 && byte > 15)) {
      throw new IcebergError('CORRUPT_DATA', 'Invalid Snappy size');
    }
    size += (byte & 127) * 2 ** shift;
    if (byte < 128) {
      break;
    }
  }
  return { cursor, size };
}

function copySnappyMatch(
  output: Uint8Array,
  words: DataView,
  written: number,
  distance: number,
  length: number,
): void {
  const from = written - distance;
  if (length >= 20 && distance >= length) {
    output.copyWithin(written, from, from + length);
  } else if (distance === 1) {
    output.fill(words.getUint8(from), written, written + length);
  } else if (length >= 20 && distance < length) {
    output.set(output.subarray(from, written), written);
    let copied = distance;
    while (copied < length) {
      const count = Math.min(copied, length - copied);
      output.copyWithin(written + copied, written, written + count);
      copied += count;
    }
  } else {
    // An overlapping backreference may read bytes written by this command.
    let i = 0;
    if (distance >= 4) {
      for (; i + 4 <= length; i += 4) {
        words.setUint32(written + i, words.getUint32(from + i, true), true);
      }
    }
    for (; i < length; i++) {
      output[written + i] = words.getUint8(from + i);
    }
  }
}

function decodeSnappy(
  input: Uint8Array,
  maxOutputLength: number,
  exact: boolean,
): Uint8Array {
  const end = input.length;
  const header = readSnappySize(input);
  let cursor = header.cursor;
  const { size } = header;
  if (exact && size !== maxOutputLength) {
    throw new IcebergError('CORRUPT_DATA', 'Unexpected Snappy size');
  }
  if (size > maxOutputLength) {
    throw new IcebergError(
      'DATA_SIZE_LIMIT',
      'Snappy block exceeds the decoded byte limit',
    );
  }

  const output = new Uint8Array(size);
  const bytes = new DataView(input.buffer, input.byteOffset, input.byteLength);
  const words = new DataView(output.buffer);
  let written = 0;
  while (cursor < end) {
    const tag = bytes.getUint8(cursor++);
    const kind = tag & 3;
    let length = (tag >>> 2) + 1;
    if (kind === 0) {
      if (length > 60) {
        const lengthBytes = length - 60;
        if (cursor + lengthBytes > end) {
          throw new IcebergError(
            'CORRUPT_DATA',
            'Truncated Snappy literal length',
          );
        }
        length = 1;
        for (let i = 0; i < lengthBytes; i++) {
          length += bytes.getUint8(cursor++) * 2 ** (8 * i);
        }
      }
      if (length > end - cursor || length > size - written) {
        throw new IcebergError('CORRUPT_DATA', 'Invalid Snappy literal length');
      }
      if (length >= 20) {
        output.set(input.subarray(cursor, cursor + length), written);
      } else {
        for (let i = 0; i < length; i++) {
          output[written + i] = bytes.getUint8(cursor + i);
        }
      }
      cursor += length;
    } else {
      const offsetBytes = kind === 3 ? 4 : kind;
      if (cursor + offsetBytes > end) {
        throw new IcebergError('CORRUPT_DATA', 'Truncated Snappy copy offset');
      }
      let distance = bytes.getUint8(cursor++);
      if (kind === 1) {
        distance += (tag & 0xe0) << 3;
        length = ((tag >>> 2) & 7) + 4;
      } else {
        distance += bytes.getUint8(cursor++) << 8;
        if (kind === 3) {
          distance +=
            (bytes.getUint8(cursor++) << 16) +
            bytes.getUint8(cursor++) * 0x1000000;
        }
      }
      if (distance === 0 || distance > written || length > size - written) {
        throw new IcebergError('CORRUPT_DATA', 'Invalid Snappy copy');
      }
      copySnappyMatch(output, words, written, distance, length);
    }
    written += length;
  }
  if (written !== size) {
    throw new IcebergError('CORRUPT_DATA', 'Truncated Snappy block');
  }
  return output;
}
