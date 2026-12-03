import { ColumnCryptoMetaDataField } from '../thrift-fields.js';
import { IcebergError } from '../../errors.js';
import {
  readParquetDictionaryPage, type ParquetDictionaryReader,
} from '../dictionary.js';
import {
  readParquetBloom,
  type ParquetBloomReader,
} from '../read/encoding/bloom.js';
import { Module, moduleAAD, unframe } from './modules.js';
import { openColumnPage } from './open-column.js';
import type { ReaderOptions } from './read-group.js';
import type { ModularParquet } from './read.js';

export function modularBloom(
  { file, start, context }: ReaderOptions,
): ParquetBloomReader {
  return async (group, ordinal, index) => {
    const chunk = group.columns[index];
    if (
      !chunk?.meta_data ||
      chunk.file_path ||
      chunk.encrypted_column_metadata
    ) {
      return;
    }
    const encrypted = chunk.crypto_metadata;
    if (
      encrypted &&
      !Object.hasOwn(
        encrypted,
        ColumnCryptoMetaDataField.encryptionWithFooterKey,
      )
    ) {
      return;
    }
    return readParquetBloom(
      file,
      chunk.meta_data,
      start,
      encrypted
        ? (bytes, header) =>
            unframe(
              bytes,
              context,
              moduleAAD(
                context,
                header ? Module.BloomHeader : Module.BloomBitset,
                group.ordinal ?? ordinal,
                index,
              ),
            )
        : undefined,
    );
  };
}

export function modularDictionary(
  { file, start, context, ctr, pageLimits }: ReaderOptions,
): ParquetDictionaryReader {
  return async (group, ordinal, index) => {
    const chunk = group.columns[index];
    if (
      !chunk?.meta_data ||
      chunk.file_path ||
      chunk.encrypted_column_metadata
    ) {
      return;
    }
    const encrypted = chunk.crypto_metadata;
    if (
      encrypted &&
      (ctr ||
        !Object.hasOwn(
          encrypted,
          ColumnCryptoMetaDataField.encryptionWithFooterKey,
        ))
    ) {
      return;
    }
    return readParquetDictionaryPage(
      file,
      chunk.meta_data,
      start,
      encrypted
        ? (bytes) => {
            const page = openColumnPage(
              bytes,
              0,
              context,
              group.ordinal ?? ordinal,
              index,
              undefined,
              false,
              pageLimits,
            );
            if (page.end !== bytes.length) {
              throw new IcebergError(
                'CORRUPT_DATA',
                'Invalid encrypted Parquet dictionary size',
              );
            }
            return Buffer.concat(page.parts);
          }
        : undefined,
    );
  };
}

export function modularPageIndexes(
  { file, start, context }: ReaderOptions,
): ModularParquet['pageIndexes'] {
  return (group, ordinal) => {
    return {
      footerOffset: start,
      read(from, to) {
        return file.read(from, to - from);
      },
      open(bytes, index, kind) {
        const encrypted = group.columns[index]?.crypto_metadata;
        if (
          !encrypted ||
          !Object.hasOwn(
            encrypted,
            ColumnCryptoMetaDataField.encryptionWithFooterKey,
          )
        ) {
          throw new IcebergError(
            'ENCRYPTION_FAILED',
            'Parquet page index requires an authenticated column',
          );
        }
        const ciphertext = Buffer.from(
          bytes.buffer,
          bytes.byteOffset,
          bytes.byteLength,
        );
        return unframe(
          ciphertext,
          context,
          moduleAAD(
            context,
            kind === 'column' ? Module.ColumnIndex : Module.OffsetIndex,
            group.ordinal ?? ordinal,
            index,
          ),
        );
      },
    };
  };
}
