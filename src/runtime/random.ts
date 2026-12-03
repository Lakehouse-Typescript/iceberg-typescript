import { createRequire } from 'node:module';
import { IcebergError } from '../errors.js';
import { isRecord } from '../metadata/schema/values.js';

type CryptoModule = Pick<typeof import('node:crypto'),
  'randomBytes' | 'randomUUID'>;
let crypto: CryptoModule | undefined;

function isCryptoModule(module: unknown): module is CryptoModule {
  return isRecord(module) && typeof module.randomBytes === 'function' &&
    typeof module.randomUUID === 'function';
}

function writerCrypto(): CryptoModule {
  if (crypto) {
    return crypto;
  }
  const module: unknown = createRequire(import.meta.url)('node:crypto');
  if (!isCryptoModule(module)) {
    throw new IcebergError('INTERNAL_ERROR', 'Missing Node random functions');
  }
  return (crypto = module);
}

export function randomBytes(length: number): Buffer<ArrayBuffer> {
  return writerCrypto().randomBytes(length);
}

export function randomUuid(): string {
  return writerCrypto().randomUUID();
}
