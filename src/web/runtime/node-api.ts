import { IcebergError } from '../../errors.js';
import { posix } from 'node:path';
export { isDeepStrictEqual } from '../crypto/equality.js';
export { Buffer } from 'buffer';

const unicode = new TextDecoder('utf-8', { fatal: true });
const endian =
  new Uint8Array(new Uint16Array([1]).buffer)[0] === 1 ? 'LE' : 'BE';

export function endianness(): 'LE' | 'BE' {
  return endian;
}
export function isMarkedAsUntransferable(): false {
  return false;
}

export function isAscii(bytes: Uint8Array): boolean {
  for (const byte of bytes) {
    if (byte > 127) {
      return false;
    }
  }
  return true;
}

export function isUtf8(bytes: Uint8Array): boolean {
  try {
    if (bytes.length <= 65_536) {
      unicode.decode(bytes);
    } else {
      const decoder = new TextDecoder('utf-8', { fatal: true });
      for (let offset = 0; offset < bytes.length; offset += 65_536) {
        decoder.decode(bytes.subarray(offset, offset + 65_536), {
          stream: true,
        });
      }
      decoder.decode();
    }
    return true;
  } catch {
    return false;
  }
}

export const types = {
  isMap: (value: unknown): value is Map<unknown, unknown> =>
    value instanceof Map,
  isUint8Array: (value: unknown): value is Uint8Array =>
    value instanceof Uint8Array,
  // Proxy detection is unavailable. Use the regular row conversion path.
  isProxy: () => true,
};

export function createRequire(): (specifier: string) => unknown {
  return (specifier) => {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      `Cannot load ${specifier} in the web entry point`,
    );
  };
}

export function fileURLToPath(value: string | URL): string {
  const url = typeof value === 'string' ? new URL(value) : value;
  if (url.protocol !== 'file:' || url.hostname || /%2f/i.test(url.pathname)) {
    throw new IcebergError('INVALID_ARGUMENT', 'Invalid file URL');
  }
  return decodeURIComponent(url.pathname);
}

export function pathToFileURL(path: string): URL {
  const absolute = posix.resolve(path);
  const suffix = path.endsWith('/') && !absolute.endsWith('/') ? '/' : '';
  return new URL(
    'file://' + absolute.split('/').map(encodeURIComponent).join('/') + suffix,
  );
}
