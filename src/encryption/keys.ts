import { ENCRYPTION_KEY_ID } from '../table/properties.js';
import { IcebergError } from '../errors.js';
import crypto, {
  createCipheriv,
  createDecipheriv,
  getCiphers,
} from 'node:crypto';
import { createRequire } from 'node:module';
import { versions } from 'node:process';
import type { AvroField } from '../avro/schema/index.js';
import { compile } from '../avro/schema/type.js';
import { asLong, object } from '../metadata/schema/values.js';
import type { EncryptedKey, TableMetadata } from '../metadata/index.js';
import { binary } from '../values/index.js';
import { aesGcmNonceBytes, aesGcmTagBytes, cipherOverhead }
  from './framing.js';
import { millisecondsPerDay } from '../units/time.js';

const keyReuseWindowMs = 730 * millisecondsPerDay;

export interface EncryptionOptions {
  /** Uses the caller's KMS to unwrap a key under the table's master key. */
  unwrapKey(
    wrappedKey: Uint8Array,
    masterKeyId: string,
  ): Promise<Uint8Array> | Uint8Array;
  /**
   * Accepts Parquet AES_GCM_CTR_V1, whose page payloads have no GCM
   * authentication tag.
   */
  allowParquetCtr?: boolean;
}

export interface EncryptionWriteOptions extends EncryptionOptions {
  /** Uses the caller's KMS to wrap a key under the table's master key. */
  wrapKey(
    key: Uint8Array,
    masterKeyId: string,
  ): Promise<Uint8Array> | Uint8Array;
  /**
   * Lets the caller's KMS generate and wrap a new intermediate key in a single
   * request.
   */
  generateKey?(
    masterKeyId: string,
    keyLength: number,
  ): Promise<GeneratedKey> | GeneratedKey;
}

interface GeneratedKey {
  key: Uint8Array;
  wrapped: Uint8Array;
}

export interface EncryptionWriter {
  masterKeyId: string;
  keyLength: number;
  kms: EncryptionWriteOptions;
}

export interface SnapshotKeyUpdates {
  keyId: string;
  added: EncryptedKey[];
  wrappingKey: EncryptedKey;
}

export async function unwrapRootManifestKey(
  metadata: TableMetadata,
  encryptedMetadata: string,
  encryptedById: string | undefined,
  options?: EncryptionOptions,
): Promise<Uint8Array> {
  const bytes = base64Key(encryptedMetadata);
  if (encryptedById === undefined) {
    return bytes;
  }
  if (!options) {
    throw new IcebergError(
      'ENCRYPTION_FAILED',
      'Encrypted root manifests require encryption.unwrapKey',
    );
  }
  if (encryptedById === metadata.properties?.[ENCRYPTION_KEY_ID]) {
    return options.unwrapKey(bytes, encryptedById);
  }
  const matches = (metadata['encryption-keys'] ?? [])
    .filter((key) => key['key-id'] === encryptedById);
  const wrapping = matches[0];
  const master = metadata.properties?.[ENCRYPTION_KEY_ID];
  const timestamp = wrapping?.properties?.KEY_TIMESTAMP;
  if (
    matches.length !== 1 || !wrapping || !master ||
    wrapping['encrypted-by-id'] !== master ||
    !timestamp || !/^\d+$/.test(timestamp)
  ) {
    throw new IcebergError(
      'INVALID_METADATA', 'Invalid root manifest key chain',
    );
  }
  const key = await options.unwrapKey(
    base64Key(wrapping['encrypted-key-metadata']), master,
  );
  return openBlock(
    bytes, key, Buffer.from(timestamp), 'root manifest key metadata',
  );
}

export interface FileKey {
  key: Uint8Array;
  aad: Uint8Array;
  length: bigint | null;
}

const keyFields: AvroField[] = [
  { name: 'encryption_key', type: 'bytes' },
  { name: 'aad_prefix', type: ['null', 'bytes'], default: null },
];
const keyMetadata = compile({
  type: 'record',
  name: 'FileKey',
  fields: [
    ...keyFields,
    { name: 'file_length', type: ['null', 'long'], default: null },
  ],
});
const legacyKeyMetadata = compile({
  type: 'record',
  name: 'LegacyFileKey',
  fields: keyFields,
});
const nativeAes192Gcm =
  !versions.deno || getCiphers().includes('aes-192-gcm');
type GcmFactory = typeof import('@noble/ciphers/aes.js').gcm;
let gcm: GcmFactory | undefined;

function isGcmFactory(value: unknown): value is GcmFactory {
  return typeof value === 'function';
}

function aes192Gcm(key: Uint8Array, nonce: Uint8Array, aad: Uint8Array) {
  if (!gcm) {
    const loaded: unknown = createRequire(import.meta.url)(
      '@noble/ciphers/aes.js',
    );
    const fallback = object(loaded, 'AES-GCM fallback').gcm;
    if (!isGcmFactory(fallback)) {
      throw new IcebergError('INTERNAL_ERROR', 'Missing AES-GCM fallback');
    }
    gcm = fallback;
  }
  return gcm(key, nonce, aad);
}

function keyAlgorithm(
  key: Uint8Array,
): 'aes-128-gcm' | 'aes-192-gcm' | 'aes-256-gcm' {
  if (!(key instanceof Uint8Array)) {
    throw new IcebergError(
      'ENCRYPTION_FAILED',
      'Expected bytes for the AES-GCM key',
    );
  }
  switch (key.byteLength) {
    case 16:
      return 'aes-128-gcm';
    case 24:
      return 'aes-192-gcm';
    case 32:
      return 'aes-256-gcm';
    default:
      throw new IcebergError('ENCRYPTION_FAILED', 'Invalid AES-GCM key length');
  }
}

export function openBlock(
  input: Uint8Array,
  key: Uint8Array,
  aad: Uint8Array,
  location: string,
): Buffer {
  if (input.length < cipherOverhead) {
    throw new IcebergError(
      'CORRUPT_DATA',
      `Truncated AES-GCM block in ${location}`,
    );
  }
  const algorithm = keyAlgorithm(key);
  const tagOffset = input.length - aesGcmTagBytes;
  try {
    if (algorithm === 'aes-192-gcm' && !nativeAes192Gcm) {
      return Buffer.from(
        aes192Gcm(key, input.subarray(0, aesGcmNonceBytes), aad).decrypt(
          input.subarray(aesGcmNonceBytes),
        ),
      );
    }
    const cipher = createDecipheriv(
      algorithm,
      key,
      input.subarray(0, aesGcmNonceBytes),
      { authTagLength: aesGcmTagBytes },
    );
    cipher.setAAD(aad);
    cipher.setAuthTag(input.subarray(tagOffset));
    const plaintext = cipher.update(
      input.subarray(aesGcmNonceBytes, tagOffset),
    );
    cipher.final();
    return plaintext;
  } catch {
    throw new IcebergError(
      'ENCRYPTION_FAILED',
      `AES-GCM authentication failed for ${location}`,
    );
  }
}

export function sealBlock(
  input: Uint8Array,
  key: Uint8Array,
  aad: Uint8Array,
): Buffer {
  const nonce = crypto.randomBytes(aesGcmNonceBytes);
  const algorithm = keyAlgorithm(key);
  if (algorithm === 'aes-192-gcm' && !nativeAes192Gcm) {
    return Buffer.concat([nonce, aes192Gcm(key, nonce, aad).encrypt(input)]);
  }
  const cipher = createCipheriv(algorithm, key, nonce, {
    authTagLength: aesGcmTagBytes,
  });
  cipher.setAAD(aad);
  return Buffer.concat([
    nonce,
    cipher.update(input),
    cipher.final(),
    cipher.getAuthTag(),
  ]);
}

export function parseFileKey(input: Uint8Array): FileKey {
  if (input[0] !== 1) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      'Unsupported Iceberg encryption key metadata version',
    );
  }
  const data = Buffer.from(
    input.buffer,
    input.byteOffset + 1,
    input.byteLength - 1,
  );
  let decoded: unknown;
  try {
    decoded = keyMetadata.fromBuffer(data);
  } catch {
    decoded = legacyKeyMetadata.fromBuffer(data);
  }
  const fields = object(decoded, 'encryption key metadata');
  const key = binary(fields.encryption_key);
  keyAlgorithm(key);
  const aad =
    fields.aad_prefix == null ? Buffer.alloc(0) : binary(fields.aad_prefix);
  const length =
    fields.file_length == null
      ? null
      : asLong(fields.file_length, 'encrypted file length');
  if (length !== null && length < 0n) {
    throw new IcebergError(
      'INVALID_METADATA',
      'Invalid encrypted file length in key metadata',
    );
  }
  return { key, aad, length };
}

export function createFileKey(writer: EncryptionWriter): FileKey {
  return {
    key: crypto.randomBytes(writer.keyLength),
    aad: crypto.randomBytes(16),
    length: null,
  };
}

export function encodeFileKey({ key, aad, length }: FileKey): Buffer {
  const metadata = keyMetadata.toBuffer({
    encryption_key: Buffer.from(key),
    aad_prefix: Buffer.from(aad),
    file_length: length,
  });
  return Buffer.concat([Buffer.of(1), metadata]);
}

function base64Key(value: string): Buffer {
  if (typeof value !== 'string') {
    throw new IcebergError('INVALID_METADATA', 'Missing wrapped key metadata');
  }
  const bytes = Buffer.from(value, 'base64');
  const canonical = bytes.toString('base64');
  if (
    bytes.length === 0 ||
    (value !== canonical && value !== canonical.replace(/=+$/, ''))
  ) {
    throw new IcebergError(
      'INVALID_METADATA',
      'Invalid Base64 in wrapped key metadata',
    );
  }
  return bytes;
}

export async function unwrapSnapshotKey(
  metadata: TableMetadata,
  keyId: string,
  options?: EncryptionOptions,
  label = 'manifest lists',
): Promise<Uint8Array> {
  if (!options) {
    throw new IcebergError(
      'ENCRYPTION_FAILED',
      `Encrypted ${label} require encryption.unwrapKey`,
    );
  }
  const keys = new Map<string, EncryptedKey>();
  for (const entry of metadata['encryption-keys'] ?? []) {
    if (
      typeof entry['key-id'] !== 'string' ||
      !entry['key-id'] ||
      keys.has(entry['key-id'])
    ) {
      throw new IcebergError(
        'INVALID_METADATA',
        'Invalid or duplicate table encryption key ID',
      );
    }
    keys.set(entry['key-id'], entry);
  }
  const fileKey = keys.get(keyId);
  const wrappingKeyId = fileKey?.['encrypted-by-id'];
  const wrappingKey =
    wrappingKeyId === undefined ? undefined : keys.get(wrappingKeyId);
  const master = metadata.properties?.[ENCRYPTION_KEY_ID];
  if (
    !fileKey ||
    !wrappingKey ||
    typeof master !== 'string' ||
    !master ||
    wrappingKey['encrypted-by-id'] !== master
  ) {
    throw new IcebergError(
      'INVALID_METADATA',
      `Invalid Iceberg encryption key chain for ${label} key ${keyId}`,
    );
  }
  const timestamp = wrappingKey.properties?.KEY_TIMESTAMP;
  if (typeof timestamp !== 'string' || !/^\d+$/.test(timestamp)) {
    throw new IcebergError(
      'INVALID_METADATA',
      'Missing or invalid wrapping key timestamp',
    );
  }
  const key = await options.unwrapKey(
    base64Key(wrappingKey['encrypted-key-metadata']),
    master,
  );
  return openBlock(
    base64Key(fileKey['encrypted-key-metadata']),
    key,
    Buffer.from(timestamp),
    `${label} key metadata`,
  );
}

export async function wrapSnapshotKey(
  state: TableMetadata,
  fileKey: Uint8Array,
  writer: EncryptionWriter,
): Promise<SnapshotKeyUpdates> {
  const added: EncryptedKey[] = [];
  const now = Date.now();
  const master = writer.masterKeyId;
  let previous: { key: EncryptedKey; timestamp: string } | undefined;
  for (const key of state['encryption-keys'] ?? []) {
    const timestamp = key.properties?.KEY_TIMESTAMP;
    if (
      key['encrypted-by-id'] !== master ||
      !timestamp ||
      !/^\d+$/.test(timestamp)
    ) {
      continue;
    }
    const age = now - Number(timestamp);
    if (age >= 0 && age < keyReuseWindowMs) {
      previous = { key, timestamp };
      break;
    }
  }

  let key: Uint8Array;
  let wrapping: EncryptedKey;
  let timestamp: string;
  if (previous) {
    wrapping = previous.key;
    timestamp = previous.timestamp;
    key = await writer.kms.unwrapKey(
      base64Key(wrapping['encrypted-key-metadata']),
      master,
    );
  } else {
    let wrapped: Uint8Array;
    if (writer.kms.generateKey) {
      ({ key, wrapped } = await writer.kms.generateKey(
        master,
        writer.keyLength,
      ));
      if (!(key instanceof Uint8Array) || key.byteLength !== writer.keyLength) {
        throw new IcebergError(
          'INVALID_RESPONSE',
          'KMS returned an invalid generated key',
        );
      }
    } else {
      key = crypto.randomBytes(writer.keyLength);
      wrapped = await writer.kms.wrapKey(key, master);
    }
    if (!(wrapped instanceof Uint8Array) || wrapped.byteLength === 0) {
      throw new IcebergError(
        'INVALID_RESPONSE',
        'KMS returned invalid wrapped key bytes',
      );
    }
    timestamp = String(now);
    wrapping = {
      'key-id': crypto.randomBytes(16).toString('base64'),
      'encrypted-by-id': master,
      'encrypted-key-metadata': Buffer.from(wrapped).toString('base64'),
      properties: { KEY_TIMESTAMP: timestamp },
    };
    added.push(wrapping);
  }
  const reference: EncryptedKey = {
    'key-id': crypto.randomBytes(16).toString('base64'),
    'encrypted-by-id': wrapping['key-id'],
    'encrypted-key-metadata': sealBlock(
      fileKey,
      key,
      Buffer.from(timestamp),
    ).toString('base64'),
  };
  added.push(reference);
  return { keyId: reference['key-id'], added, wrappingKey: wrapping };
}
