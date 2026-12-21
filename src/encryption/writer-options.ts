import { IcebergError } from '../errors.js';
import type { TableMetadata } from '../metadata/index.js';
import { ENCRYPTION_KEY_ID } from '../table/properties.js';
import type { EncryptionWriter, EncryptionWriteOptions } from './keys.js';

export function encryptionWriter(
  metadata: TableMetadata,
  kms?: EncryptionWriteOptions,
): EncryptionWriter | undefined {
  const masterKeyId = metadata.properties?.[ENCRYPTION_KEY_ID];
  if (
    masterKeyId === undefined &&
    !metadata['encryption-keys']?.length &&
    !metadata.snapshots?.some((snapshot) =>
      snapshot['key-id'] !== undefined ||
      snapshot['encrypted-key-metadata'] !== undefined)
  ) {
    return;
  }
  if (
    metadata['format-version'] < 3 ||
    typeof masterKeyId !== 'string' ||
    !masterKeyId
  ) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      'Table encryption requires an Iceberg v3 master key ID',
    );
  }
  if (!kms?.wrapKey || !kms.unwrapKey) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'Encrypted writes require encryption.wrapKey and encryption.unwrapKey',
    );
  }
  const length = metadata.properties?.['encryption.data-key-length'] ?? '16';
  if (length !== '16' && length !== '24' && length !== '32') {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'Invalid encryption.data-key-length',
    );
  }
  return { masterKeyId, keyLength: Number(length), kms };
}
