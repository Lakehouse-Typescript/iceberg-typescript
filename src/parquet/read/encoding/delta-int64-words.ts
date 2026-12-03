import { requiredValue } from '../../../required-value.js';
import { littleEndian } from '../../format.js';
import { IcebergError } from '../../../errors.js';

const lowWord = littleEndian ? 0 : 1;

export function writeConstantInt64(
  values: BigInt64Array,
  words: Uint32Array,
  index: number,
  end: number,
  deltaLow: number,
  deltaHigh: number,
): void {
  if (!deltaLow && !deltaHigh) {
    const previous = values[index - 1];
    if (previous === undefined) {
      throw new IcebergError('CORRUPT_DATA', 'Missing previous Parquet INT64');
    }
    values.fill(previous, index, end);
    return;
  }
  let word = index * 2;
  let low = words[word - 2 + lowWord];
  let high = words[word - 2 + (lowWord ^ 1)];
  if (low === undefined || high === undefined) {
    throw new IcebergError('CORRUPT_DATA', 'Missing previous Parquet INT64');
  }
  for (; index < end; index++, word += 2) {
    const sum: number = low + deltaLow;
    low = sum >>> 0;
    high = (high + deltaHigh + Number(sum > 0xffff_ffff)) >>> 0;
    words[word + lowWord] = low;
    words[word + (lowWord ^ 1)] = high;
  }
}

export function writePackedInt64(
  words: Uint32Array,
  index: number,
  length: number,
  minimumLow: number,
  minimumHigh: number,
  deltas: Uint32Array,
): void {
  let word = index * 2;
  let low = words[word - 2 + lowWord];
  let high = words[word - 2 + (lowWord ^ 1)];
  if (low === undefined || high === undefined || length > deltas.length) {
    throw new IcebergError('CORRUPT_DATA', 'Missing Parquet INT64 deltas');
  }
  // The low word can carry twice after adding the minimum and relative delta.
  for (let entry = 0; entry < length; entry++, word += 2) {
    const sum: number = low + minimumLow + requiredValue(
      deltas[entry],
      "writePackedInt64 deltas element",
    );
    low = sum >>> 0;
    high = (high + minimumHigh + (sum - low) / 0x1_0000_0000) >>> 0;
    words[word + lowWord] = low;
    words[word + (lowWord ^ 1)] = high;
  }
}

export function readWideInt64Deltas(
  data: Uint8Array,
  width: number,
  values: BigInt64Array,
  index: number,
  length: number,
  minimum: bigint,
): void {
  let previous = values[index - 1];
  if (previous === undefined) {
    throw new IcebergError('CORRUPT_DATA', 'Missing previous Parquet INT64');
  }
  const bitsPerValue = BigInt(width);
  const mask = (1n << bitsPerValue) - 1n;
  const view = new DataView(data.buffer, data.byteOffset, data.byteLength);
  let offset = 0;
  let word = 0n;
  let bits = 0;
  for (let entry = 0; entry < length; entry++) {
    while (bits < width) {
      word |= BigInt(view.getUint8(offset++)) << BigInt(bits);
      bits += 8;
    }
    previous = BigInt.asIntN(64, previous + minimum + (word & mask));
    word >>= bitsPerValue;
    bits -= width;
    values[index++] = previous;
  }
}
