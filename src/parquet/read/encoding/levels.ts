import { IcebergError } from '../../../errors.js';
import { parquetEncodingId as encodings } from '../../format.js';
import type { ParquetReadCursor } from '../file/cursor.js';
import { readParquetHybrid } from './packed.js';

export type LevelValues = Uint8Array | Uint32Array;

function levelArray(count: number, maximum: number): LevelValues {
  return maximum <= 255 ? new Uint8Array(count) : new Uint32Array(count);
}

function levelWidth(maximum: number): number {
  return 32 - Math.clz32(maximum);
}

export function readLevelsV1(
  cursor: ParquetReadCursor,
  count: number,
  maximum: number,
  encoding: number,
): LevelValues {
  const levels = levelArray(count, maximum);
  const width = levelWidth(maximum);
  if (encoding === encodings.BIT_PACKED) {
    const bytes = cursor.take(Math.ceil((count * width) / 8));
    const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
    if (width === 1) {
      for (let i = 0; i < count; i++) {
        levels[i] = (view.getUint8(i >>> 3) >>> (7 - (i & 7))) & 1;
      }
    } else {
      let bit = 0;
      for (let i = 0; i < count; i++) {
        let value = 0;
        for (let j = 0; j < width; j++, bit++) {
          value =
            (value << 1) |
            ((view.getUint8(Math.floor(bit / 8)) >>> (7 - (bit % 8))) & 1);
        }
        levels[i] = value;
      }
    }
  } else if (encoding === encodings.RLE) {
    readParquetHybrid(cursor.take(cursor.uint32()), width, levels);
  } else {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      'Unsupported Parquet level encoding',
    );
  }
  return levels;
}

export function readLevelsV2(
  bytes: Uint8Array,
  count: number,
  maximum: number,
): LevelValues | undefined {
  if (!maximum) {
    if (bytes.length) {
      throw new IcebergError('CORRUPT_DATA', 'Invalid Parquet level length');
    }
    return;
  }
  const levels = levelArray(count, maximum);
  readParquetHybrid(bytes, levelWidth(maximum), levels);
  return levels;
}
