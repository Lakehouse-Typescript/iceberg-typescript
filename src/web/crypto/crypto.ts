import { requiredValue } from '../../required-value.js';
import { IcebergError } from '../../errors.js';
import { sha256 } from '@noble/hashes/sha2.js';
import { loadAes } from './aes.js';
import { randomBytes } from './random.js';

export { randomBytes, randomUuid as randomUUID } from './random.js';

const noBytes = new Uint8Array(0);
const cipherName = /^aes-(128|192|256)-(ctr|gcm)$/;
let aes: ReturnType<typeof loadAes> | undefined;

export function createHash(algorithm: string) {
  if (algorithm !== 'sha256') {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      `Unsupported digest ${algorithm}`,
    );
  }
  const hash = sha256.create();
  return {
    update(input: Uint8Array | string) {
      hash.update(typeof input === 'string' ? Buffer.from(input) : input);
      return this;
    },
    digest(encoding?: BufferEncoding): Buffer | string {
      const bytes = Buffer.from(hash.digest());
      return encoding ? bytes.toString(encoding) : bytes;
    },
  };
}

function counterAt(initial: Uint8Array, blocks: number): Uint8Array {
  const counter = Uint8Array.from(initial);
  let carry = blocks;
  for (let index = counter.length - 1; index >= 0 && carry; index--) {
    const next = requiredValue(
      counter[index],
      "counterAt counter element",
    ) + carry;
    counter[index] = next & 255;
    carry = Math.floor(next / 256);
  }
  return counter;
}

function cipher(
  algorithm: string,
  key: Uint8Array,
  iv: Uint8Array,
  decrypt: boolean,
) {
  const [, bits, mode] = cipherName.exec(algorithm) ?? [];
  if (!bits || key.byteLength !== Number(bits) / 8) {
    throw new IcebergError(
      'ENCRYPTION_FAILED',
      'Invalid AES cipher or key length',
    );
  }
  const { ctr, gcm } = (aes ??= loadAes());
  if (iv.byteLength !== (mode === 'ctr' ? ctr.nonceLength : gcm.nonceLength)) {
    throw new IcebergError(
      'ENCRYPTION_FAILED',
      'Invalid AES initialization vector length',
    );
  }

  let aad: Uint8Array | undefined;
  let tag: Uint8Array | undefined;
  let processed = 0;
  return {
    setAAD(bytes: Uint8Array) {
      aad = bytes;
    },
    setAuthTag(bytes: Uint8Array) {
      tag = bytes;
    },
    update(input: Uint8Array): Buffer {
      if (mode === 'ctr') {
        const skip = processed % 16;
        const initial = counterAt(iv, Math.floor(processed / 16));
        processed += input.length;
        const padded = skip
          ? Buffer.concat([Buffer.alloc(skip), input])
          : input;
        return Buffer.from(ctr(key, initial).encrypt(padded).subarray(skip));
      }
      const authenticated = gcm(key, iv, aad);
      if (decrypt) {
        if (tag?.byteLength !== gcm.tagLength) {
          throw new IcebergError(
            'ENCRYPTION_FAILED',
            'Missing AES-GCM authentication tag',
          );
        }
        return Buffer.from(authenticated.decrypt(Buffer.concat([input, tag])));
      }
      const output = authenticated.encrypt(input);
      tag = output.subarray(output.length - gcm.tagLength);
      return Buffer.from(output.subarray(0, output.length - gcm.tagLength));
    },
    final(): Buffer {
      return Buffer.from(noBytes);
    },
    getAuthTag(): Buffer {
      if (!tag) {
        throw new IcebergError(
          'INVALID_OPERATION',
          'Missing AES-GCM authentication tag',
        );
      }
      return Buffer.from(tag);
    },
  };
}

export const createCipheriv = (
  algorithm: string,
  key: Uint8Array,
  nonce: Uint8Array,
) => cipher(algorithm, key, nonce, false);
export const createDecipheriv = (
  algorithm: string,
  key: Uint8Array,
  nonce: Uint8Array,
) => cipher(algorithm, key, nonce, true);
export const getCiphers = () => [
  'aes-128-gcm',
  'aes-192-gcm',
  'aes-256-gcm',
  'aes-128-ctr',
  'aes-192-ctr',
  'aes-256-ctr',
];

export default { randomBytes };
