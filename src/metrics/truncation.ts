import type { Primitive } from '../metadata/index.js';
import { INT_MAX } from '../metadata/schema/values.js';
import { decodeUtf8 } from '../values/index.js';

export type MetricsMode = 'none' | 'counts' | 'full' | { truncate: number };

export const defaultMetrics = { truncate: 16 };

export function parseMetricsMode(
  property: string,
  fallback: MetricsMode,
): MetricsMode {
  const mode = property.toLowerCase();
  if (mode === 'none' || mode === 'counts' || mode === 'full') {
    return mode;
  }
  const length = Number(/^truncate\((\d+)\)$/.exec(mode)?.[1]);
  return length > 0 && length <= INT_MAX ? { truncate: length } : fallback;
}

export function truncateBound(
  type: Primitive,
  bytes: Uint8Array | null,
  mode: MetricsMode,
  upper: boolean,
): Uint8Array | null {
  if (!bytes || typeof mode !== 'object') {
    return bytes;
  }
  const { truncate } = mode;
  if (type === 'binary' && bytes.length > truncate) {
    const prefix = Uint8Array.from(bytes.subarray(0, truncate));
    if (!upper) {
      return prefix;
    }
    const view = new DataView(
      prefix.buffer,
      prefix.byteOffset,
      prefix.byteLength,
    );
    for (let prefixIndex = prefix.length - 1; prefixIndex >= 0; prefixIndex--) {
      const byte = view.getUint8(prefixIndex);
      if (byte === 255) {
        continue;
      }
      view.setUint8(prefixIndex, byte + 1);
      return prefix.subarray(0, prefixIndex + 1);
    }
    return null;
  }
  if (type === 'string' && bytes.length > truncate) {
    const characters = Array.from(decodeUtf8(bytes));
    if (characters.length <= truncate) {
      return bytes;
    }
    const prefix = characters.slice(0, truncate);
    if (!upper) {
      return Buffer.from(prefix.join(''));
    }
    for (
      let prefixIndex = prefix.length - 1;
      prefixIndex >= 0;
      prefixIndex--
    ) {
      const code = prefix[prefixIndex]?.codePointAt(0);
      if (code === undefined || code === 0x10ffff) {
        continue;
      }
      prefix.length = prefixIndex + 1;
      prefix[prefixIndex] = String.fromCodePoint(
        code === 0xd7ff ? 0xe000 : code + 1,
      );
      return Buffer.from(prefix.join(''));
    }
    return null;
  }
  return bytes;
}
