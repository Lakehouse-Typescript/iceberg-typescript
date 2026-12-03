import { packUtf8, retainedUtf8Bytes } from '../../rows/packed-utf8.js';
import type { PackedUtf8 } from '../../rows/packed-utf8.js';
import { packBinaryValues } from '../../io/read/binary-cache.js';
import type { PackedBinaryValues } from '../../io/read/binary-cache.js';
import { isArray } from '../../metadata/index.js';
import type { ColumnData } from '../types.js';
import { bytesPerMebibyte } from '../../units/bytes.js';

export const parquetCacheBudget = 32 * bytesPerMebibyte;
const parquetBinaryCacheBudget = 2 * bytesPerMebibyte;

export interface CachedBinaryPage extends PackedBinaryValues {
  readonly columnName: string;
  readonly rowStart: number;
  readonly rowEnd: number;
}

export interface CachedUtf8Page {
  columnName: string;
  rowStart: number;
  rowEnd: number;
  packed: PackedUtf8;
}

function packParquetBinary(
  pages: readonly ColumnData[],
  budget: number,
): { pages: CachedBinaryPage[]; bytes: number } | undefined {
  const packed: CachedBinaryPage[] = [];
  let bytes = 64;
  for (const { columnName, rowStart, rowEnd, columnData } of pages) {
    if (!Array.isArray(columnData) || columnData.length !== rowEnd - rowStart) {
      return;
    }
    const page = packBinaryValues(columnData, budget - bytes - 224);
    if (!page) {
      return;
    }
    bytes += 224 + page.bytes;
    packed.push({ columnName, rowStart, rowEnd, ...page.packed });
  }
  return { pages: packed, bytes };
}

function packParquetUtf8(
  pages: readonly ColumnData[],
  budget: number,
): { pages: CachedUtf8Page[]; bytes: number } | undefined {
  const retained: CachedUtf8Page[] = [];
  let bytes = 0;
  for (const page of pages) {
    const { columnName, rowStart, rowEnd } = page;
    const available = budget - bytes - 200;
    let packed = page.packedUtf8;
    if (!packed) {
      const { columnData } = page;
      if (isArray(columnData) && columnData.length === rowEnd - rowStart) {
        packed = packUtf8(columnData, columnName, available);
      }
    }
    if (!packed || packed.length !== rowEnd - rowStart) {
      return;
    }
    const size = retainedUtf8Bytes(packed);
    if (size > available) {
      return;
    }
    bytes += 200 + size;
    retained.push({ columnName, rowStart, rowEnd, packed });
  }
  return { pages: retained, bytes };
}

type ColumnSize = number | { bytes: number; binary: boolean } | undefined;

// Values from primitive pages can be returned to callers safely.
function retainedScalarBytes(
  values: Iterable<unknown, unknown, unknown>,
  bytes: number,
  budget: number,
): ColumnSize {
  for (const value of values) {
    if (
      value === null ||
      typeof value === 'number' ||
      typeof value === 'boolean'
    ) {
      bytes += 8;
    } else if (typeof value === 'bigint') {
      bytes += 32;
    } else if (typeof value === 'string') {
      bytes += 24 + value.length * 2;
    } else {
      return { bytes, binary: value instanceof Uint8Array };
    }
    if (bytes > budget) {
      return;
    }
  }
  return bytes;
}

function measureCachedColumn(
  pages: readonly ColumnData[],
  buffers: Set<ArrayBufferLike>,
  bytes: number,
  budget: number,
): ColumnSize {
  for (const page of pages) {
    bytes += 200 + (page.structParentValidity?.byteLength ?? 0);
    const packedInt32 = page.packedInt32;
    if (packedInt32) {
      // A fallback reader can materialize the scalar array.
      bytes +=
        packedInt32.intValues.byteLength +
        (packedInt32.nullBitmap?.byteLength ?? 0) +
        packedInt32.length * 8;
      if (bytes > budget) {
        return;
      }
      continue;
    }
    const { columnData } = page;
    if (ArrayBuffer.isView(columnData)) {
      if (!buffers.has(columnData.buffer)) {
        bytes += columnData.buffer.byteLength;
        buffers.add(columnData.buffer);
      }
    } else {
      const measured = retainedScalarBytes(columnData, bytes, budget);
      if (typeof measured !== 'number') {
        return measured;
      }
      bytes = measured;
    }
    if (bytes > budget) {
      return;
    }
  }
  return bytes;
}

export function isolateCachedBuffers(chunks: Map<string, ColumnData[]>): void {
  for (const [name, pages] of chunks) {
    chunks.set(
      name,
      pages.map((page) => {
        if (page.packedInt32) {
          return page;
        }
        const data = page.columnData;
        return ArrayBuffer.isView(data)
          ? {
              ...page,
              columnData: Buffer.isBuffer(data)
                ? Uint8Array.from(data)
                : data.slice(),
            }
          : page;
      }),
    );
  }
}

export function retainGroupColumns(
  chunks: ReadonlyMap<string, ColumnData[]>,
  preferUtf8: boolean,
  initialBytes: number,
  cachedBytes: number,
) {
  let bytes = initialBytes;
  const buffers = new Set<ArrayBufferLike>();
  let binary: Map<string, CachedBinaryPage[]> | undefined;
  let binaryBytes = 0;
  let utf8: Map<string, CachedUtf8Page[]> | undefined;
  let retained: Map<string, ColumnData[]> | undefined;
  for (const [name, pages] of chunks) {
    bytes += 144 + name.length * 2;
    if (preferUtf8 && pages.every((page) => page.utf8)) {
      const packed = packParquetUtf8(pages, parquetCacheBudget - bytes);
      if (packed) {
        (utf8 ??= new Map()).set(name, packed.pages);
        (retained ??= new Map(chunks)).delete(name);
        bytes += packed.bytes;
        continue;
      }
    }
    const measured = measureCachedColumn(
      pages,
      buffers,
      bytes,
      parquetCacheBudget,
    );
    if (measured === undefined) {
      return;
    }
    if (typeof measured === 'number') {
      bytes = measured;
      continue;
    }
    bytes = measured.bytes;
    if (measured.binary) {
      const room = parquetCacheBudget - cachedBytes - bytes;
      const available =
        Math.min(parquetBinaryCacheBudget, room) - binaryBytes;
      const packed = available > 0
        ? packParquetBinary(pages, available)
        : undefined;
      if (packed) {
        (binary ??= new Map()).set(name, packed.pages);
        binaryBytes += packed.bytes;
      }
    }
    (retained ??= new Map(chunks)).delete(name);
  }
  if (binary && cachedBytes + bytes + binaryBytes > parquetCacheBudget) {
    binary = undefined;
    binaryBytes = 0;
  }
  if (retained?.size === 0 && !binary && !utf8) {
    return;
  }
  return { bytes: bytes + binaryBytes, binary, utf8, retained };
}
