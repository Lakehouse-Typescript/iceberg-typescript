import { createRequire } from 'node:module';
import { IcebergError } from '../../errors.js';
import { isRecord } from '../../metadata/schema/values.js';

type AesModule = Pick<typeof import('@noble/ciphers/aes.js'), 'ctr' | 'gcm'>;

function isAesModule(module: unknown): module is AesModule {
  return isRecord(module) && typeof module.ctr === 'function' &&
    typeof module.gcm === 'function';
}

export function loadAes(): AesModule {
  const require = createRequire(import.meta.url);
  const module: unknown = require('@noble/ciphers/aes.js');
  if (!isAesModule(module)) {
    throw new IcebergError('INTERNAL_ERROR', 'Missing AES ciphers');
  }
  return module;
}
