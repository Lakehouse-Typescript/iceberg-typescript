import { ByteBudgetCache } from '../../io/read/byte-budget-cache.js';
import { ownBinaryValues } from '../../io/read/binary-cache.js';
import {
  isolateCachedBuffers,
  parquetCacheBudget,
  retainGroupColumns,
} from './scan-cache-columns.js';
import type {
  CachedBinaryPage,
  CachedUtf8Page,
} from './scan-cache-columns.js';
import { isArray, isRecord } from '../../metadata/index.js';
import type { parquetNativeColumns } from '../../metadata/name-mapping.js';
import type { ParquetReadProjection } from '../../io/read/projection.js';
import type { ParquetFooter } from './file/footer.js';
import type { WireStruct } from '../thrift.js';
import { parquetUtf8Chunk } from './pages/index.js';
import type { ColumnData, FileMetaData } from '../types.js';
import type { ParquetFooterLayout } from './file/layout.js';
import { bytesPerKibibyte, bytesPerMebibyte } from '../../units/bytes.js';

type ParquetCacheEntry =
  | {
      kind: 'footer';
      footer: ParquetFooter;
      footerLayout?: ParquetFooterLayout;
      bytes: number;
    }
  | { kind: 'index'; index: WireStruct; bytes: number }
  | {
      kind: 'valueDictionary';
      values: ReadonlySet<string | number>;
      bytes: number;
    }
  | {
      kind: 'group';
      chunks: ReadonlyMap<string, ColumnData[]>;
      complete: boolean;
      bytes: number;
      binary?: ReadonlyMap<string, CachedBinaryPage[]>;
      utf8?: ReadonlyMap<string, CachedUtf8Page[]>;
    };

const parquetCacheEntries = 512;
const parquetNestedGroupBudget = 4 * bytesPerMebibyte;
const largeParquetFooter = 32 * bytesPerKibibyte;

export function cachedParquetChunks(
  entry: Extract<ParquetCacheEntry, { kind: 'group' }>,
): ReadonlyMap<string, ColumnData[]> {
  if (!entry.binary && !entry.utf8) {
    return entry.chunks;
  }
  const chunks = new Map(entry.chunks);
  for (const [name, pages] of entry.binary ?? []) {
    chunks.set(
      name,
      pages.map((page) => ({
        columnName: page.columnName,
        rowStart: page.rowStart,
        rowEnd: page.rowEnd,
        columnData: ownBinaryValues(page),
      })),
    );
  }
  for (const [name, pages] of entry.utf8 ?? []) {
    chunks.set(
      name,
      pages.map(({ columnName, rowStart, rowEnd, packed }) =>
        parquetUtf8Chunk(columnName, rowStart, rowEnd, packed),
      ),
    );
  }
  return chunks;
}

function retainedValues(budget: number) {
  let remaining = budget;
  const buffers = new Set<ArrayBufferLike>();
  function admit(value: unknown): boolean {
    if (
      value == null ||
      typeof value === 'number' ||
      typeof value === 'boolean'
    ) {
      return remaining >= 0;
    }
    if (typeof value === 'bigint') {
      remaining -= 32;
    } else if (typeof value === 'string') {
      remaining -= 24 + value.length * 2;
    } else if (ArrayBuffer.isView(value)) {
      remaining -= 64;
      if (!buffers.has(value.buffer)) {
        buffers.add(value.buffer);
        remaining -= value.buffer.byteLength;
      }
    } else if (isArray(value)) {
      remaining -= 40 + value.length * 8;
      if (remaining >= 0) {
        for (const child of value) {
          if (!admit(child)) {
            return false;
          }
        }
      }
    } else {
      if (!isRecord(value)) {
        return false;
      }
      const prototype: unknown = Object.getPrototypeOf(value);
      if (prototype !== null && prototype !== Object.prototype) {
        return false;
      }
      remaining -= 64;
      for (const child of Object.values(value)) {
        remaining -= 32;
        if (!admit(child)) {
          return false;
        }
      }
    }
    return remaining >= 0;
  }
  return {
    admit,
    reserve(bytes: number) {
      remaining -= bytes;
    },
    get remaining() {
      return remaining;
    },
  };
}

function nestedGroupSize(
  chunks: ReadonlyMap<string, ColumnData[]>,
  overhead: number,
): number | undefined {
  const size = retainedValues(parquetNestedGroupBudget - overhead);
  const { admit } = size;
  for (const [name, pages] of chunks) {
    size.reserve(144 + name.length * 2);
    for (const page of pages) {
      size.reserve(200);
      if (!admit(page.structParentValidity)) {
        return;
      }
      const list = page.packedUtf8List;
      if (list) {
        if (
          !admit(list.valueOffsets) ||
          !admit(list.nullBitmap) ||
          !admit(list.elements.data) ||
          !admit(list.elements.valueOffsets) ||
          !admit(list.elements.nullBitmap)
        ) {
          return;
        }
      } else if (page.packedUtf8) {
        if (
          !admit(page.packedUtf8.data) ||
          !admit(page.packedUtf8.valueOffsets) ||
          !admit(page.packedUtf8.nullBitmap)
        ) {
          return;
        }
        // The scalar reader can materialize and retain the strings on the same
        // page.
        size.reserve(
          40 +
            page.packedUtf8.length * 32 +
            page.packedUtf8.data.byteLength * 2,
        );
      } else if (page.packedInt32) {
        if (
          !admit(page.packedInt32.intValues) ||
          !admit(page.packedInt32.nullBitmap)
        ) {
          return;
        }
        size.reserve(40 + page.packedInt32.length * 8);
      } else if (!admit(page.columnData)) {
        return;
      }
      if (size.remaining < 0) {
        return;
      }
    }
  }
  return parquetNestedGroupBudget - size.remaining;
}

export class ParquetScanCache {
  private readonly entries = new ByteBudgetCache<ParquetCacheEntry>(
    parquetCacheBudget, parquetCacheEntries,
  );

  get(key: string): ParquetCacheEntry | undefined {
    return this.entries.get(key);
  }

  private remember(
    key: string,
    entry: ParquetCacheEntry,
    replace = false,
  ): void {
    this.entries.set(key, entry, replace ? undefined : { keepExisting: true });
  }

  rememberFooterLayout(
    key: string,
    metadata: FileMetaData,
    footerLayout: ParquetFooterLayout,
    bytes: number,
  ): void {
    const entry = this.entries.peek(key);
    if (
      entry?.kind !== 'footer' ||
      entry.footerLayout ||
      entry.footer.metadata !== metadata
    ) {
      return;
    }
    this.remember(
      key,
      { ...entry, footerLayout, bytes: entry.bytes + bytes },
      true,
    );
  }

  rememberFooter(
    key: string, footer: ParquetFooter, replace = false,
  ): void {
    const overhead = bytesPerKibibyte + key.length * 2;
    if (footer.metadata.metadata_length >= largeParquetFooter) {
      // Large serialized footers can contain fields that the scan has already
      // discarded.
      const size = retainedValues(parquetCacheBudget - overhead);
      if (size.admit(footer)) {
        this.remember(key, {
          kind: 'footer',
          footer,
          bytes: parquetCacheBudget - size.remaining,
        }, replace);
      }
      return;
    }
    const bytes =
      overhead +
      footer.suffix.buffer.byteLength +
      footer.metadata.metadata_length * 24;
    this.remember(key, { kind: 'footer', footer, bytes }, replace);
  }

  rememberIndex(key: string, index: WireStruct, length: number): void {
    const bytes = 128 + key.length * 2 + length * 24;
    this.remember(key, { kind: 'index', index, bytes });
  }

  rememberValueDictionary(
    key: string,
    values: ReadonlySet<string | number>,
  ): void {
    let bytes = 128 + key.length * 2 + values.size * 48;
    if (bytes > 128 * bytesPerKibibyte) {
      return;
    }
    for (const value of values) {
      if (typeof value === 'string') {
        bytes += 24 + value.length * 2;
      }
      if (bytes > 128 * bytesPerKibibyte) {
        return;
      }
    }
    this.remember(key, { kind: 'valueDictionary', values, bytes });
  }

  rememberIntegerGroup(
    key: string,
    chunks: ReadonlyMap<string, ColumnData[]>,
  ): void {
    const previous = this.entries.peek(key);
    if (previous?.kind === 'group') {
      const combined = new Map(previous.chunks);
      for (const [name, pages] of chunks) {
        if (!combined.has(name)) {
          combined.set(name, pages);
        }
      }
      if (combined.size === previous.chunks.size) {
        return;
      }
      chunks = combined;
    }
    this.rememberGroup(key, chunks, false, undefined, true);
  }

  rememberGroup(
    key: string,
    chunks: ReadonlyMap<string, ColumnData[]>,
    isolateBuffers = false,
    nativeColumns?: ParquetReadProjection[typeof parquetNativeColumns],
    replace = false,
  ): void {
    const bytes = 256 + key.length * 2;
    if (nativeColumns === 'nested') {
      // The unfiltered Arrow scan copies decoded nested values into owned
      // buffers.
      const size = nestedGroupSize(chunks, bytes);
      if (size !== undefined) {
        this.remember(key, {
          kind: 'group',
          chunks,
          complete: true,
          bytes: size,
        });
        return;
      }
    }
    const packed = retainGroupColumns(
      chunks,
      nativeColumns === 'utf8',
      bytes,
      this.entries.storedBytes,
    );
    if (!packed) {
      return;
    }
    const { binary, utf8 } = packed;
    let { retained } = packed;
    const complete =
      retained === undefined ||
      retained.size + (binary?.size ?? 0) + (utf8?.size ?? 0) === chunks.size;
    if (isolateBuffers || retained) {
      // A byte value returned from a sibling column can expose the entire
      // shared buffer.
      retained ??= new Map(chunks);
      isolateCachedBuffers(retained);
    }
    this.remember(
      key,
      {
        kind: 'group',
        chunks: retained ?? chunks,
        complete,
        bytes: packed.bytes,
        ...(binary && { binary }),
        ...(utf8 && { utf8 }),
      },
      replace,
    );
  }
}

export const localParquetScanCache = new ParquetScanCache();
