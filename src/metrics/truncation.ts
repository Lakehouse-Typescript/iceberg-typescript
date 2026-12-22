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

function truncateStringBound(
  bytes: Uint8Array,
  truncate: number,
  upper: boolean,
): Uint8Array | null {
  const value = decodeUtf8(bytes);
  let end = 0;
  let count = 0;
  for (const character of value) {
    if (count === truncate) {
      break;
    }
    end += character.length;
    count++;
  }
  if (end === value.length) {
    return bytes;
  }
  if (!upper) {
    return Buffer.from(value.slice(0, end));
  }
  for (let last = end; last > 0;) {
    let start = last - 1;
    const unit = value.charCodeAt(start);
    if (unit >= 0xdc00 && unit <= 0xdfff) {
      start--;
    }
    const code = value.codePointAt(start);
    if (code !== undefined && code !== 0x10ffff) {
      const next = code === 0xd7ff ? 0xe000 : code + 1;
      return Buffer.from(value.slice(0, start) + String.fromCodePoint(next));
    }
    last = start;
  }
  return null;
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
    return truncateStringBound(bytes, truncate, upper);
  }
  return bytes;
}
