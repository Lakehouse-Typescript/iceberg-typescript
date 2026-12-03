import { createRequire } from 'node:module';
import { IcebergError } from '../errors.js';
import { isRecord } from '../metadata/schema/values.js';

type Bzip2Module = typeof import('./bzip2.js');
type XzModule = typeof import('./xz.js');
let bzip2: Bzip2Module | undefined;
let xz: XzModule | undefined;

function loadBzip2(): Bzip2Module {
  const module: unknown = createRequire(import.meta.url)('./bzip2.js');
  if (isBzip2Module(module)) {
    return module;
  }
  throw new IcebergError('INTERNAL_ERROR', 'Missing bzip2 decoder');
}

function isBzip2Module(module: unknown): module is Bzip2Module {
  return isRecord(module) && typeof module.decompressBzip2 === 'function';
}

function loadXz(): XzModule {
  const module: unknown = createRequire(import.meta.url)('./xz.js');
  if (isXzModule(module)) {
    return module;
  }
  throw new IcebergError('INTERNAL_ERROR', 'Missing xz decoder');
}

function isXzModule(module: unknown): module is XzModule {
  return isRecord(module) && typeof module.decompressXz === 'function';
}

export function decompressBzip2(input: Uint8Array, limit: number): Buffer {
  return (bzip2 ??= loadBzip2()).decompressBzip2(input, limit);
}

export function decompressXz(input: Buffer, limit: number): Buffer {
  return (xz ??= loadXz()).decompressXz(input, limit);
}
