import {
  BoundingBoxField,
  ColumnChunkField,
  ColumnCryptoMetaDataField,
  ColumnMetaDataField,
  FileMetaDataField,
  GeospatialStatisticsField,
  IntTypeField,
  LogicalTypeField,
  RowGroupField,
  SchemaElementField,
  VariantTypeField,
} from '../thrift-fields.js';
import { IcebergError } from '../../errors.js';
import { parquetColumnSizes } from '../layout.js';
import { plaintextParquetBloomModules } from '../read/encoding/bloom.js';
import { parseParquetFooter } from '../read/file/footer.js';
import {
  Compact, WireNumber, wireStruct, wireStructures, type WireStruct,
} from '../thrift.js';
import type { RowGroup } from '../types.js';
import {
  chunkRange, footerStart, frame, maxModuleCount, Module, moduleAAD,
  ParquetEncryptionSizeError, plainMagic,
} from './modules.js';
import type { CryptoContext } from './modules.js';
import { plainIndex, rebaseOffsetIndex, sealColumn } from './seal-column.js';

interface EncryptedIndex {
  group: number;
  column: number;
  wire: WireStruct;
  offsets: Uint8Array;
  bounds?: Uint8Array;
}

interface BatchOutput {
  parts: Uint8Array[];
  position: number;
}

interface PlainBatch {
  input: Buffer;
  footerOffset: number;
  context: CryptoContext;
}

interface WireGroup {
  group: WireStruct;
  columns: readonly WireStruct[];
}

function columnMetadata(target: WireGroup, index: number): WireStruct {
  const column = wireStruct(
    target.columns[index]?.[ColumnChunkField.metaData],
  );
  if (!column) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'Invalid Parquet column to encrypt',
    );
  }
  return column;
}

function restoreDoubleCoordinates(column: WireStruct) {
  const bbox = wireStruct(
    wireStruct(column[ColumnMetaDataField.geospatialStatistics])?.[
      GeospatialStatisticsField.bbox
    ],
  );
  if (!bbox) {
    return;
  }
  const coordinates: (keyof WireStruct)[] = [
    BoundingBoxField.xmin,
    BoundingBoxField.xmax,
    BoundingBoxField.ymin,
    BoundingBoxField.ymax,
    BoundingBoxField.zmin,
    BoundingBoxField.zmax,
    BoundingBoxField.mmin,
    BoundingBoxField.mmax,
  ];
  for (const axis of coordinates) {
    const coordinate = bbox[axis];
    if (typeof coordinate === 'number') {
      bbox[axis] = new WireNumber(Compact.Double, coordinate);
    }
  }
}

function sealGroupColumn(
  { input, context, footerOffset }: PlainBatch,
  target: WireGroup,
  chunk: RowGroup['columns'][number],
  ordinal: number,
  index: number,
  rows: bigint,
  output: BatchOutput,
  indexes: EncryptedIndex[],
): bigint {
  if (!chunk.meta_data || chunk.file_path) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'Invalid Parquet column to encrypt',
    );
  }
  const range = chunkRange(chunk.meta_data, footerOffset);
  const plainOffsets = plainIndex(
    input, chunk.offset_index_offset, chunk.offset_index_length, footerOffset,
  );
  const sealed = sealColumn(
    input.subarray(range.start, range.start + range.size),
    context,
    ordinal,
    index,
    range.dictionary,
    plainOffsets !== undefined,
  );
  const wire = target.columns[index];
  if (!wire) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'Invalid Parquet column to encrypt',
    );
  }
  wire[ColumnChunkField.fileOffset] = 0n;
  wire[ColumnChunkField.cryptoMetadata] = {
    [ColumnCryptoMetaDataField.encryptionWithFooterKey]: {},
  };
  delete wire[ColumnChunkField.offsetIndexOffset];
  delete wire[ColumnChunkField.offsetIndexLength];
  delete wire[ColumnChunkField.columnIndexOffset];
  delete wire[ColumnChunkField.columnIndexLength];
  const { position } = output;
  const offsets = plainOffsets &&
    rebaseOffsetIndex(plainOffsets, sealed.pages, rows, range.start, position);
  if (offsets) {
    const bounds = plainIndex(
      input, chunk.column_index_offset, chunk.column_index_length, footerOffset,
    );
    indexes.push({
      group: ordinal, column: index, wire, offsets, ...(bounds && { bounds }),
    });
  }
  const column = columnMetadata(target, index);
  const uncompressed = BigInt(sealed.uncompressedSize);
  const compressed = BigInt(sealed.bytes.length);
  column[ColumnMetaDataField.totalUncompressedSize] = uncompressed;
  column[ColumnMetaDataField.totalCompressedSize] = compressed;
  chunk.meta_data.total_compressed_size = compressed;
  column[ColumnMetaDataField.dataPageOffset] = BigInt(
    position + sealed.dataOffset,
  );
  if (range.dictionary) {
    column[ColumnMetaDataField.dictionaryPageOffset] = BigInt(position);
  } else {
    delete column[ColumnMetaDataField.dictionaryPageOffset];
  }
  delete column[ColumnMetaDataField.indexPageOffset];
  delete column[ColumnMetaDataField.bloomFilterOffset];
  delete column[ColumnMetaDataField.bloomFilterLength];
  restoreDoubleCoordinates(column);
  output.parts.push(sealed.bytes);
  output.position += sealed.bytes.length;
  return uncompressed;
}

function sealGroup(
  batch: PlainBatch,
  target: WireGroup,
  group: RowGroup,
  ordinal: number,
  output: BatchOutput,
  indexes: EncryptedIndex[],
) {
  const start = output.position;
  let uncompressedSize = 0n;
  for (const [index, chunk] of group.columns.entries()) {
    uncompressedSize += sealGroupColumn(
      batch, target, chunk, ordinal, index, group.num_rows, output, indexes,
    );
  }
  target.group[RowGroupField.totalByteSize] = uncompressedSize;
  target.group[RowGroupField.fileOffset] = BigInt(start);
  target.group[RowGroupField.totalCompressedSize] = BigInt(
    output.position - start,
  );
  target.group[RowGroupField.ordinal] = new WireNumber(Compact.Short, ordinal);
}

function sealIndexes(
  context: CryptoContext,
  indexes: readonly EncryptedIndex[],
  output: BatchOutput,
) {
  for (const { group, column, wire, bounds } of indexes) {
    if (!bounds) {
      continue;
    }
    const sealed = frame(
      bounds,
      context,
      moduleAAD(context, Module.ColumnIndex, group, column),
    );
    wire[ColumnChunkField.columnIndexOffset] = BigInt(output.position);
    wire[ColumnChunkField.columnIndexLength] = sealed.length;
    output.parts.push(sealed);
    output.position += sealed.length;
  }
  for (const { group, column, wire, offsets } of indexes) {
    const sealed = frame(
      offsets,
      context,
      moduleAAD(context, Module.OffsetIndex, group, column),
    );
    wire[ColumnChunkField.offsetIndexOffset] = BigInt(output.position);
    wire[ColumnChunkField.offsetIndexLength] = sealed.length;
    output.parts.push(sealed);
    output.position += sealed.length;
  }
}

function sealGroupBlooms(
  { input, context, footerOffset }: PlainBatch,
  target: WireGroup,
  group: RowGroup,
  ordinal: number,
  output: BatchOutput,
) {
  for (const [index, chunk] of group.columns.entries()) {
    const bloom = chunk.meta_data &&
      plaintextParquetBloomModules(input, chunk.meta_data, footerOffset);
    if (!bloom) {
      continue;
    }
    const header = frame(
      bloom.header,
      context,
      moduleAAD(context, Module.BloomHeader, ordinal, index),
    );
    const bitset = frame(
      bloom.bitset,
      context,
      moduleAAD(context, Module.BloomBitset, ordinal, index),
    );
    const column = columnMetadata(target, index);
    const size = header.length + bitset.length;
    column[ColumnMetaDataField.bloomFilterOffset] = BigInt(output.position);
    column[ColumnMetaDataField.bloomFilterLength] = size;
    output.parts.push(header, bitset);
    output.position += size;
  }
}

function restoreByteAnnotations(footer: WireStruct) {
  for (const element of wireStructures(
    footer[FileMetaDataField.schema],
    'schema',
  )) {
    const logical = wireStruct(element[SchemaElementField.logicalType]);
    const variant = wireStruct(logical?.[LogicalTypeField.variant]);
    if (typeof variant?.[VariantTypeField.specificationVersion] === 'number') {
      variant[VariantTypeField.specificationVersion] = new WireNumber(
        Compact.Byte,
        variant[VariantTypeField.specificationVersion],
      );
    }
    const integer = wireStruct(logical?.[LogicalTypeField.integer]);
    if (typeof integer?.[IntTypeField.bitWidth] === 'number') {
      integer[IntTypeField.bitWidth] = new WireNumber(
        Compact.Byte,
        integer[IntTypeField.bitWidth],
      );
    }
  }
}

export function sealParquetBatch(
  plaintext: Uint8Array,
  context: CryptoContext,
  firstGroup: number,
  position: number,
) {
  const input = Buffer.from(
    plaintext.buffer, plaintext.byteOffset, plaintext.byteLength,
  );
  const footerOffset = footerStart(
    input.subarray(-8), input.length, plainMagic,
  );
  // Thrift fields can refer to their input bytes. Retain only the footer, never
  // the plaintext pages.
  const { metadata, wire: footer } = parseParquetFooter(
    Buffer.from(input.subarray(footerOffset, -8)),
  );
  if (firstGroup + metadata.row_groups.length > maxModuleCount) {
    throw new ParquetEncryptionSizeError(
      'Too many row groups in an encrypted Parquet file',
    );
  }
  const batch = { input, context, footerOffset };
  const output: BatchOutput = { parts: [], position };
  const indexes: EncryptedIndex[] = [];
  const splitOffsets: bigint[] = [];
  const wireGroups = wireStructures(
    footer[FileMetaDataField.rowGroups],
    'row groups',
  ).map((group) => ({
    group,
    columns: wireStructures(group[RowGroupField.columns], 'row-group columns'),
  }));
  const groups = metadata.row_groups.map((group, index) => {
    const target = wireGroups[index];
    if (!target) {
      throw new IcebergError(
        'INVALID_ARGUMENT',
        'Invalid Parquet row group to encrypt',
      );
    }
    const ordinal = firstGroup + index;
    splitOffsets.push(BigInt(output.position));
    sealGroup(batch, target, group, ordinal, output, indexes);
    return { group, target, ordinal };
  });
  sealIndexes(context, indexes, output);
  for (const { group, target, ordinal } of groups) {
    sealGroupBlooms(batch, target, group, ordinal, output);
  }
  restoreByteAnnotations(footer);
  delete footer[FileMetaDataField.rowGroups];
  return {
    footer,
    ...output,
    splitOffsets,
    columnSizes: parquetColumnSizes(metadata),
    rowGroups: wireGroups.map(({ group }) => group),
    rows: metadata.num_rows,
  };
}
