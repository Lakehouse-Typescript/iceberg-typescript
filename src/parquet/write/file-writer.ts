import { requiredValue } from '../../required-value.js';
import type { Row } from '../../rows/index.js';
import {
  BloomFilterAlgorithmField,
  BloomFilterCompressionField,
  BloomFilterHashField,
  BloomFilterHeaderField,
  BoundingBoxField,
  ColumnChunkField,
  ColumnIndexField,
  ColumnMetaDataField,
  ColumnOrderField,
  DecimalTypeField,
  FileMetaDataField,
  FiniteVectorTypeField,
  GeographyTypeField,
  GeometryTypeField,
  GeospatialStatisticsField,
  IntTypeField,
  KeyValueField,
  LogicalTypeField,
  PageEncodingStatsField,
  RowGroupField,
  SchemaElementField,
  StatisticsField,
  TimeTypeField,
  TimeUnitField,
  VariantTypeField,
} from '../thrift-fields.js';
import { IcebergError } from '../../errors.js';
import {
  littleEndian,
  parquetMagicLE,
  parquetCodecs as codecs,
  parquetConvertedTypes as convertedTypes,
  parquetEdges as edges,
  parquetEncodingId,
  parquetOrders as orders,
  parquetPageTypeId,
  parquetRepetitions as repetitions,
  parquetTypes as physicalTypes,
} from '../format.js';
import type {
  BoundingBox,
  CompressionCodec,
  KeyValue,
  PageLocation,
  SchemaElement,
} from '../types.js';
import type { ByteWriter } from './pages/byte-writer.js';
import { parquetSchemaPaths } from '../layout.js';
import { maxSchemaElements } from '../schema.js';
import { Compact, WireNumber, writeCompactStruct } from '../thrift.js';
import type {
  ChunkStatistics,
  Compressors,
  PageIndexes,
  WrittenColumnMetadata,
  WrittenRowGroup,
} from './types.js';
import { parquetStatistic } from './column/values.js';
import { compressSnappyPage } from '../../compression/snappy-compress.js';


function enumId(values: readonly string[], name: string): number {
  const index = values.indexOf(name);
  if (index < 0) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      `Unsupported Parquet enum value ${name}`,
    );
  }
  return index;
}

const timeUnitField = {
  MILLIS: TimeUnitField.millis,
  MICROS: TimeUnitField.micros,
  NANOS: TimeUnitField.nanos,
};

function logicalType(
  logical: SchemaElement['logical_type'],
): Row | undefined {
  if (!logical) {
    return;
  }
  switch (logical.type) {
    case 'STRING':
      return { [LogicalTypeField.string]: {} };
    case 'MAP':
      return { [LogicalTypeField.map]: {} };
    case 'LIST':
      return { [LogicalTypeField.list]: {} };
    case 'FINITE_VECTOR':
      return {
        [LogicalTypeField.finiteVector]: {
          [FiniteVectorTypeField.numElements]: logical.numElements,
        },
      };
    case 'ENUM':
      return { [LogicalTypeField.enum]: {} };
    case 'DECIMAL':
      return {
        [LogicalTypeField.decimal]: {
          [DecimalTypeField.scale]: logical.scale,
          [DecimalTypeField.precision]: logical.precision,
        },
      };
    case 'DATE':
      return { [LogicalTypeField.date]: {} };
    case 'TIME':
    case 'TIMESTAMP': {
      const field =
        logical.type === 'TIME'
          ? LogicalTypeField.time
          : LogicalTypeField.timestamp;
      return {
        [field]: {
          [TimeTypeField.isAdjustedToUTC]: logical.isAdjustedToUTC,
          [TimeTypeField.unit]: { [timeUnitField[logical.unit]]: {} },
        },
      };
    }
    case 'INTEGER':
      return {
        [LogicalTypeField.integer]: {
          [IntTypeField.bitWidth]: new WireNumber(
            Compact.Byte,
            logical.bitWidth,
          ),
          [IntTypeField.isSigned]: logical.isSigned,
        },
      };
    case 'NULL':
      return { [LogicalTypeField.unknown]: {} };
    case 'JSON':
      return { [LogicalTypeField.json]: {} };
    case 'BSON':
      return { [LogicalTypeField.bson]: {} };
    case 'UUID':
      return { [LogicalTypeField.uuid]: {} };
    case 'FLOAT16':
      return { [LogicalTypeField.float16]: {} };
    case 'VARIANT':
      return {
        [LogicalTypeField.variant]: {
          [VariantTypeField.specificationVersion]: new WireNumber(
            Compact.Byte,
            logical.specification_version ?? 1,
          ),
        },
      };
    case 'GEOMETRY':
      return {
        [LogicalTypeField.geometry]: { [GeometryTypeField.crs]: logical.crs },
      };
    case 'GEOGRAPHY':
      return {
        [LogicalTypeField.geography]: {
          [GeographyTypeField.crs]: logical.crs,
          [GeographyTypeField.algorithm]:
            logical.algorithm && enumId(edges, logical.algorithm),
        },
      };
    case 'FILE':
      // Parquet Format 2.14.0 defines FILE as an empty FileType struct.
      return { [LogicalTypeField.file]: {} };
  }
}

function schemaElement(element: SchemaElement): Row {
  return {
    [SchemaElementField.type]:
      element.type && enumId(physicalTypes, element.type),
    [SchemaElementField.typeLength]: element.type_length,
    [SchemaElementField.repetitionType]:
      element.repetition_type && enumId(repetitions, element.repetition_type),
    [SchemaElementField.name]: element.name,
    [SchemaElementField.numChildren]: element.num_children,
    [SchemaElementField.convertedType]:
      element.converted_type && enumId(convertedTypes, element.converted_type),
    [SchemaElementField.scale]: element.scale,
    [SchemaElementField.precision]: element.precision,
    [SchemaElementField.fieldId]: element.field_id,
    [SchemaElementField.logicalType]: logicalType(element.logical_type),
  };
}

function statistics(
  element: SchemaElement,
  stats: ChunkStatistics,
): Row {
  const lower = parquetStatistic(element, stats.min_value, false);
  const upper = parquetStatistic(element, stats.max_value, true);
  return {
    [StatisticsField.nullCount]: stats.null_count,
    [StatisticsField.maxValue]: upper.bytes,
    [StatisticsField.minValue]: lower.bytes,
    [StatisticsField.isMaxValueExact]: upper.truncated ? false : undefined,
    [StatisticsField.isMinValueExact]: lower.truncated ? false : undefined,
    [StatisticsField.nanCount]: stats.nan_count,
  };
}

function bounds(box: BoundingBox): Record<string, WireNumber> {
  const fields: Record<string, WireNumber> = {};
  const axes: [string, number | undefined][] = [
    [BoundingBoxField.xmin, box.xmin],
    [BoundingBoxField.xmax, box.xmax],
    [BoundingBoxField.ymin, box.ymin],
    [BoundingBoxField.ymax, box.ymax],
    [BoundingBoxField.zmin, box.zmin],
    [BoundingBoxField.zmax, box.zmax],
    [BoundingBoxField.mmin, box.mmin],
    [BoundingBoxField.mmax, box.mmax],
  ];
  for (const [key, value] of axes) {
    if (value !== undefined) {
      fields[key] = new WireNumber(Compact.Double, value);
    }
  }
  return fields;
}

function columnMetadata(
  column: WrittenColumnMetadata,
  element: SchemaElement,
): Row {
  const spatial = column.geospatial_statistics;
  return {
    [ColumnMetaDataField.type]: enumId(physicalTypes, column.type),
    [ColumnMetaDataField.encodings]: column.encodings.map(
      (encoding) => parquetEncodingId[encoding],
    ),
    [ColumnMetaDataField.pathInSchema]: column.path_in_schema,
    [ColumnMetaDataField.codec]: enumId(codecs, column.codec),
    [ColumnMetaDataField.numValues]: column.num_values,
    [ColumnMetaDataField.totalUncompressedSize]:
      column.total_uncompressed_size,
    [ColumnMetaDataField.totalCompressedSize]: column.total_compressed_size,
    [ColumnMetaDataField.dataPageOffset]: column.data_page_offset,
    [ColumnMetaDataField.dictionaryPageOffset]: column.dictionary_page_offset,
    [ColumnMetaDataField.statistics]:
      column.statistics && statistics(element, column.statistics),
    [ColumnMetaDataField.encodingStats]: column.encoding_stats?.map(
      (entry) => ({
        [PageEncodingStatsField.pageType]: parquetPageTypeId[entry.page_type],
        [PageEncodingStatsField.encoding]: parquetEncodingId[entry.encoding],
        [PageEncodingStatsField.count]: entry.count,
      }),
    ),
    [ColumnMetaDataField.bloomFilterOffset]: column.bloom_filter_offset,
    [ColumnMetaDataField.bloomFilterLength]: column.bloom_filter_length,
    [ColumnMetaDataField.geospatialStatistics]: spatial && {
      [GeospatialStatisticsField.bbox]: spatial.bbox && bounds(spatial.bbox),
      [GeospatialStatisticsField.geospatialTypes]: spatial.geospatial_types,
    },
  };
}

export function writeOffsetIndex(
  writer: ByteWriter,
  pages: readonly PageLocation[],
): void {
  const nextField = 1 << 4;
  writer.appendUint8(nextField | Compact.List);
  const count = pages.length;
  writer.appendUint8(
    (Math.min(count, 15) << 4) | (count ? Compact.Struct : Compact.Byte),
  );
  if (count >= 15) {
    writer.appendVarInt(count);
  }
  for (const page of pages) {
    writer.appendUint8(nextField | Compact.Long);
    writer.appendZigZag(page.offset);
    writer.appendUint8(nextField | Compact.Int);
    writer.appendZigZag(page.compressed_page_size);
    writer.appendUint8(nextField | Compact.Long);
    writer.appendZigZag(page.first_row_index);
    writer.appendUint8(0);
  }
  writer.appendUint8(0);
}

function flatSchemaLeaves(
  schema: readonly SchemaElement[],
): Map<string, SchemaElement> | undefined {
  if (schema.length < 2 || schema.length > maxSchemaElements ||
    schema[0]?.num_children !== schema.length - 1) {
    return;
  }
  const leaves = new Map<string, SchemaElement>();
  for (let index = 1; index < schema.length; index++) {
    const element = schema[index];
    if (!element || (element.num_children ?? 0) !== 0) {
      return;
    }
    leaves.set(element.name, element);
  }
  return leaves;
}

function footerColumnElements(
  schema: SchemaElement[],
): (path: readonly string[]) => SchemaElement | undefined {
  const flat = flatSchemaLeaves(schema);
  if (flat) {
    return (path) => {
      const name = path[0];
      if (path.length === 1 && name !== undefined) {
        return flat.get(name);
      }
    };
  }
  const paths = parquetSchemaPaths(schema);
  return (path) => paths.get(JSON.stringify(path))?.at(-1)?.element;
}

export class ParquetWriter {
  readonly rowGroups: WrittenRowGroup[] = [];
  readonly pendingIndexes: PageIndexes[] = [];
  rowCount = 0n;
  readonly writer: ByteWriter;
  readonly schema: SchemaElement[];
  readonly codec: CompressionCodec;
  readonly compressors: Compressors;
  private readonly kvMetadata: KeyValue[] | undefined;

  constructor({
    writer,
    schema,
    codec,
    compressors,
    kvMetadata,
  }: {
    writer: ByteWriter;
    schema: SchemaElement[];
    codec: CompressionCodec;
    compressors?: Compressors;
    kvMetadata?: KeyValue[];
  }) {
    this.writer = writer;
    this.schema = schema;
    this.codec = codec;
    this.compressors = { SNAPPY: compressSnappyPage, ...compressors };
    this.kvMetadata = kvMetadata;
    writer.appendUint32(parquetMagicLE);
  }

  writeIndexes(): void {
    const { writer } = this;
    for (const { chunk, columnIndex } of this.pendingIndexes) {
      if (!columnIndex || columnIndex.min_values.length <= 1) {
        continue;
      }
      const offset = writer.position;
      writeCompactStruct(
        writer,
        {
          [ColumnIndexField.nullPages]: columnIndex.null_pages,
          [ColumnIndexField.minValues]: columnIndex.min_values,
          [ColumnIndexField.maxValues]: columnIndex.max_values,
          [ColumnIndexField.boundaryOrder]: enumId(
            orders,
            columnIndex.boundary_order,
          ),
          [ColumnIndexField.nullCounts]: columnIndex.null_counts,
          [ColumnIndexField.nanCounts]: columnIndex.nan_counts,
        },
        true,
      );
      chunk.column_index_offset = BigInt(offset);
      chunk.column_index_length = writer.position - offset;
    }
    for (const { chunk, offsetIndex } of this.pendingIndexes) {
      if (!offsetIndex || offsetIndex.page_locations.length <= 1) {
        continue;
      }
      const offset = writer.position;
      writeOffsetIndex(writer, offsetIndex.page_locations);
      chunk.offset_index_offset = BigInt(offset);
      chunk.offset_index_length = writer.position - offset;
    }
    for (const { chunk, bloomFilter } of this.pendingIndexes) {
      if (!bloomFilter) {
        continue;
      }
      const offset = writer.position;
      writeCompactStruct(
        writer,
        {
          [BloomFilterHeaderField.numBytes]: bloomFilter.byteLength,
          [BloomFilterHeaderField.algorithm]: {
            [BloomFilterAlgorithmField.block]: {},
          },
          [BloomFilterHeaderField.hash]: { [BloomFilterHashField.xxhash]: {} },
          [BloomFilterHeaderField.compression]: {
            [BloomFilterCompressionField.uncompressed]: {},
          },
        },
        true,
      );
      if (littleEndian) {
        writer.appendBytes(
          new Uint8Array(
            bloomFilter.buffer,
            bloomFilter.byteOffset,
            bloomFilter.byteLength,
          ),
        );
      } else {
        for (const word of bloomFilter) {
          writer.appendUint32(word);
        }
      }
      chunk.meta_data.bloom_filter_offset = BigInt(offset);
      chunk.meta_data.bloom_filter_length = writer.position - offset;
    }
    this.pendingIndexes.length = 0;
  }

  finish(): void {
    this.writeIndexes();
    const { writer } = this;
    const columnElement = footerColumnElements(this.schema);
    const start = writer.offset;
    writeCompactStruct(
      writer,
      {
        [FileMetaDataField.version]: 2,
        [FileMetaDataField.schema]: this.schema.map(schemaElement),
        [FileMetaDataField.numRows]: this.rowCount,
        [FileMetaDataField.rowGroups]: this.rowGroups.map((group) => ({
          [RowGroupField.columns]: group.columns.map((chunk) => {
            const path = chunk.meta_data.path_in_schema;
            const element = requiredValue(
              columnElement(path),
              "finish lookup result",
            );
            return {
              [ColumnChunkField.fileOffset]: chunk.file_offset,
              [ColumnChunkField.metaData]: columnMetadata(
                chunk.meta_data,
                element,
              ),
              [ColumnChunkField.offsetIndexOffset]: chunk.offset_index_offset,
              [ColumnChunkField.offsetIndexLength]: chunk.offset_index_length,
              [ColumnChunkField.columnIndexOffset]: chunk.column_index_offset,
              [ColumnChunkField.columnIndexLength]: chunk.column_index_length,
            };
          }),
          [RowGroupField.totalByteSize]: group.total_byte_size,
          [RowGroupField.numRows]: group.num_rows,
          [RowGroupField.totalCompressedSize]: group.total_compressed_size,
        })),
        [FileMetaDataField.keyValueMetadata]: this.kvMetadata?.map((item) => ({
          [KeyValueField.key]: item.key,
          [KeyValueField.value]: item.value,
        })),
        [FileMetaDataField.createdBy]: 'iceberg-typescript',
        [FileMetaDataField.columnOrders]: this.schema
          .filter((element) => element.type)
          .map(() => ({ [ColumnOrderField.typeOrder]: {} })),
      },
      true,
    );
    writer.appendUint32(writer.offset - start);
    writer.appendUint32(parquetMagicLE);
  }
}
