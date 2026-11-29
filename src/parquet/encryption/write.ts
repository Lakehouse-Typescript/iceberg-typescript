import {
  EncryptionAlgorithmField,
  FileAadField,
  FileCryptoMetaDataField,
  FileMetaDataField,
} from '../thrift-fields.js';
import { parquetGcmModuleOverhead } from '../format.js';
import crypto from 'node:crypto';
import {
  createFileKey, encodeFileKey, type EncryptionWriter,
} from '../../encryption/keys.js';
import { IcebergError } from '../../errors.js';
import { compactStruct, type WireStruct } from '../thrift.js';
import {
  encryptedMagic, frame, Module, moduleAAD, trailer,
} from './modules.js';
import type { CryptoContext } from './modules.js';
import { sealParquetBatch } from './seal.js';

export class EncryptedParquetAppender {
  private readonly key: ReturnType<typeof createFileKey>;
  private readonly context: CryptoContext;
  private readonly crypto: Uint8Array;
  private readonly rowGroups: WireStruct[] = [];
  private readonly splitOffsets: bigint[] = [];
  private readonly columnSizes = new Map<number, bigint>();
  private footer: WireStruct | undefined;
  private rows = 0n;
  private position = encryptedMagic.length;

  constructor(writer: EncryptionWriter) {
    this.key = createFileKey(writer);
    const unique = crypto.randomBytes(8);
    this.context = {
      key: this.key.key,
      aad: Buffer.concat([this.key.aad, unique]),
      location: 'Parquet output',
    };
    this.crypto = compactStruct({
      [FileCryptoMetaDataField.encryptionAlgorithm]: {
        [EncryptionAlgorithmField.aesGcmV1]: {
          [FileAadField.aadFileUnique]: unique,
          [FileAadField.supplyAadPrefix]: true,
        },
      },
    });
  }

  append(
    plaintext: Uint8Array,
    remainingBytes?: bigint,
    validate?: () => void,
  ): Uint8Array[] | undefined {
    const batch = sealParquetBatch(
      plaintext,
      this.context,
      this.rowGroups.length,
      this.position,
    );
    const footer = this.footer ?? batch.footer;
    const rows = this.rows + batch.rows;
    const first = !this.footer;
    if (remainingBytes !== undefined) {
      const candidate = compactStruct({
        ...footer,
        [FileMetaDataField.numRows]: rows,
        [FileMetaDataField.rowGroups]: this.rowGroups.concat(batch.rowGroups),
      });
      const tailSize =
        this.crypto.length + parquetGcmModuleOverhead + candidate.length + 8;
      if (
        BigInt(batch.position - (first ? 0 : this.position) + tailSize) >
        remainingBytes
      ) {
        return;
      }
    }
    validate?.();
    this.footer = footer;
    this.rows = rows;
    this.position = batch.position;
    this.rowGroups.push(...batch.rowGroups);
    this.splitOffsets.push(...batch.splitOffsets);
    for (const [id, size] of batch.columnSizes) {
      this.columnSizes.set(id, (this.columnSizes.get(id) ?? 0n) + size);
    }
    return first ? [encryptedMagic, ...batch.parts] : batch.parts;
  }

  finish() {
    if (!this.footer) {
      throw new IcebergError(
        'INVALID_OPERATION',
        'Cannot finish an empty encrypted Parquet file',
      );
    }
    const footer = compactStruct({
      ...this.footer,
      [FileMetaDataField.numRows]: this.rows,
      [FileMetaDataField.rowGroups]: this.rowGroups,
    });
    const encrypted = frame(
      footer,
      this.context,
      moduleAAD(this.context, Module.Footer),
    );
    const tail = trailer(this.crypto.length + encrypted.length, encryptedMagic);
    return {
      bytes: Buffer.concat([this.crypto, encrypted, tail]),
      keyMetadata: encodeFileKey(this.key),
      splitOffsets: this.splitOffsets,
      columnSizes: this.columnSizes,
    };
  }
}

export function sealParquet(plaintext: Uint8Array, writer: EncryptionWriter) {
  const appender = new EncryptedParquetAppender(writer);
  const parts = appender.append(plaintext);
  if (!parts) {
    throw new IcebergError('ENCRYPTION_FAILED', 'Cannot encrypt Parquet');
  }
  const { bytes: tail, ...layout } = appender.finish();
  return { bytes: Buffer.concat([...parts, tail]), ...layout };
}
