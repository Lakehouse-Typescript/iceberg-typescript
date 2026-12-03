import type { BufferRangeFile } from '../../../io/files/file-io.js';
import type { RowGroup } from '../../types.js';
import type { ParquetMembership } from './types.js';

export function plaintextParquetMembership(
  file: BufferRangeFile,
  footerOffset: number,
  rememberDictionary?: ParquetMembership['rememberDictionary'],
  valueDictionaries?: ParquetMembership['valueDictionaries'],
): ParquetMembership {
  function column(group: RowGroup, index: number) {
    const chunk = group.columns[index];
    if (
      !chunk?.meta_data ||
      chunk.file_path ||
      chunk.crypto_metadata ||
      chunk.encrypted_column_metadata
    ) {
      return;
    }
    return chunk.meta_data;
  }
  return {
    ...(rememberDictionary && { rememberDictionary }),
    ...(valueDictionaries && { valueDictionaries }),
    async bloom(group, _ordinal, index) {
      const metadata = column(group, index);
      if (metadata) {
        const { readParquetBloom } = await import('../encoding/bloom.js');
        return readParquetBloom(file, metadata, footerOffset);
      }
    },
    async dictionary(group, _ordinal, index) {
      const metadata = column(group, index);
      if (metadata) {
        const { readParquetDictionaryPage } =
          await import('../../dictionary.js');
        return readParquetDictionaryPage(file, metadata, footerOffset);
      }
    },
  };
}
