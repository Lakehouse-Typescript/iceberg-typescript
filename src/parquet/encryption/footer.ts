import {
  EncryptionAlgorithmField,
  FileAadField,
  FileCryptoMetaDataField,
} from '../thrift-fields.js';
import type { ParquetPageLimits } from '../read/limits.js';
import { parseFileKey } from '../../encryption/keys.js';
import { IcebergError } from '../../errors.js';
import type { BufferRangeFile } from '../../io/files/file-io.js';
import { parquetFooterLimit } from '../../io/read/limits.js';
import { parseParquetFooter } from '../read/file/footer.js';
import { readCompactStruct, wireStruct } from '../thrift.js';
import {
  encryptedMagic, footerStart, Module, moduleAAD, reader, unframe,
} from './modules.js';
import { modularParquetReader, type ModularParquet } from './read.js';

export async function openModularParquet(
  file: BufferRangeFile,
  keyMetadata: Uint8Array,
  location: string,
  allowCtr = false,
  inspectStatistics = false,
): Promise<ModularParquet> {
  const open = await openModularParquetFooter(
    file,
    keyMetadata,
    location,
    allowCtr,
  );
  return open(file, inspectStatistics);
}

export async function openModularParquetFooter(
  file: BufferRangeFile,
  keyMetadata: Uint8Array,
  location: string,
  allowCtr = false,
  maxFooterBytes?: number,
): Promise<
  (
    range: BufferRangeFile,
    inspectStatistics: boolean,
    pageLimits?: ParquetPageLimits,
  ) => ModularParquet
> {
  const footerLimit = parquetFooterLimit(maxFooterBytes);
  if (file.size < 12) {
    throw new IcebergError('CORRUPT_DATA', 'Truncated encrypted Parquet file');
  }
  const start = footerStart(
    await file.read(file.size - 8, 8),
    file.size,
    encryptedMagic,
    footerLimit,
  );
  const contents = await file.read(start, file.size - start - 8);
  const crypto = reader(contents);
  const algorithm = wireStruct(
    readCompactStruct(crypto)[FileCryptoMetaDataField.encryptionAlgorithm],
  );
  const gcm = wireStruct(algorithm?.[EncryptionAlgorithmField.aesGcmV1]);
  const ctr = wireStruct(algorithm?.[EncryptionAlgorithmField.aesGcmCtrV1]);
  if (Boolean(gcm) === Boolean(ctr)) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      'Unsupported Parquet encryption algorithm',
    );
  }
  if (ctr && allowCtr !== true) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      'AES_GCM_CTR_V1 requires encryption.allowParquetCtr',
    );
  }
  const parameters = gcm ?? ctr;
  if (!parameters) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      'Unsupported Parquet encryption algorithm',
    );
  }
  const key = parseFileKey(keyMetadata);
  if (key.length !== null && key.length !== BigInt(file.size)) {
    throw new IcebergError(
      'CORRUPT_DATA',
      'Conflicting encrypted Parquet file lengths',
    );
  }
  const unique = parameters[FileAadField.aadFileUnique];
  if (!(unique instanceof Uint8Array) || unique.length === 0) {
    throw new IcebergError(
      'CORRUPT_DATA',
      'Missing encrypted Parquet file identifier',
    );
  }
  const prefix = parameters[FileAadField.aadPrefix];
  if (
    prefix !== undefined &&
    (!(prefix instanceof Uint8Array) || !Buffer.from(key.aad).equals(prefix))
  ) {
    throw new IcebergError(
      'ENCRYPTION_FAILED',
      'Parquet file AAD prefix does not match Iceberg key metadata',
    );
  }
  if (parameters[FileAadField.supplyAadPrefix] && key.aad.length === 0) {
    throw new IcebergError(
      'ENCRYPTION_FAILED',
      'Missing encrypted Parquet file AAD prefix',
    );
  }
  const context = {
    key: key.key,
    aad: Buffer.concat([key.aad, unique]),
    location,
  };
  const footer = unframe(
    contents.subarray(crypto.offset),
    context,
    moduleAAD(context, Module.Footer),
  );
  const { metadata, statistics } = parseParquetFooter(
    footer, true, footerLimit,
  );
  return (range, inspectStatistics, pageLimits) =>
    modularParquetReader(
      { file: range, start, context, ctr: Boolean(ctr), pageLimits },
      metadata,
      inspectStatistics ? statistics : undefined,
    );
}
