import { IcebergError } from '../../../errors.js';
import {
  BoundingBoxField,
  ColumnMetaDataField,
  GeospatialStatisticsField,
  KeyValueField,
  PageEncodingStatsField,
  SizeStatisticsField,
  StatisticsField,
} from '../../thrift-fields.js';
import type {
  ColumnMetaData, KeyValue, SchemaElement, Statistics,
} from '../../types.js';
import {
  parquetCodecs, parquetEncodings, parquetPageTypes, parquetTypes,
} from '../../format.js';
import {
  readParquetBound, type ParquetColumnStatistics,
} from '../../layout.js';
import { wireList, wireStruct, wireStructures } from '../../thrift.js';
import type { WireStruct } from '../../thrift.js';

const text = new TextDecoder('utf-8', { ignoreBOM: true });

export function string(value: unknown, label: string): string {
  if (!(value instanceof Uint8Array)) {
    throw new IcebergError('CORRUPT_DATA', `Invalid Parquet ${label}`);
  }
  return text.decode(value);
}

export function list(value: unknown, label: string): unknown[] {
  const values = wireList(value);
  if (!values) {
    throw new IcebergError('CORRUPT_DATA', `Invalid Parquet ${label}`);
  }
  return values;
}

export function i64(value: unknown, label: string): bigint {
  if (typeof value !== 'bigint') {
    throw new IcebergError('CORRUPT_DATA', `Invalid Parquet ${label}`);
  }
  return value;
}

export function optionalLong(value: unknown): bigint | undefined {
  return typeof value === 'bigint' ? value : undefined;
}

export function optionalNumber(value: unknown): number | undefined {
  return typeof value === 'number' ? value : undefined;
}

export function optionalBoolean(value: unknown): boolean | undefined {
  return typeof value === 'boolean' ? value : undefined;
}

export function number(value: unknown, label: string): number {
  if (typeof value !== 'number') {
    throw new IcebergError('CORRUPT_DATA', `Invalid Parquet ${label}`);
  }
  return value;
}

export function boolean(value: unknown, label: string): boolean {
  if (typeof value !== 'boolean') {
    throw new IcebergError('CORRUPT_DATA', `Invalid Parquet ${label}`);
  }
  return value;
}

export function optionalLongs(value: unknown): bigint[] | undefined {
  const values = wireList(value);
  return values?.every((item) => typeof item === 'bigint') ? values : undefined;
}

export function enumValue<T extends string>(
  values: readonly T[],
  id: unknown,
  label: string,
): T {
  const value = typeof id === 'number' ? values[id] : undefined;
  if (value === undefined) {
    throw new IcebergError(
      'UNSUPPORTED_FEATURE',
      `Unsupported Parquet ${label} ${id}`,
    );
  }
  return value;
}

export function keyValues(values: unknown): KeyValue[] | undefined {
  if (values === undefined) {
    return;
  }
  return wireStructures(values, 'key-value metadata').map((value) => ({
    key: string(value[KeyValueField.key], 'metadata key'),
    ...(value[KeyValueField.value] !== undefined && {
      value: string(value[KeyValueField.value], 'metadata value'),
    }),
  }));
}

function stats(
  wire: WireStruct,
  element: SchemaElement,
): Statistics & { nan_count?: bigint | undefined } {
  const result: Statistics & { nan_count?: bigint | undefined } = {
    null_count: optionalLong(wire[StatisticsField.nullCount]),
    distinct_count: optionalLong(wire[StatisticsField.distinctCount]),
    is_max_value_exact: optionalBoolean(wire[StatisticsField.isMaxValueExact]),
    is_min_value_exact: optionalBoolean(wire[StatisticsField.isMinValueExact]),
    nan_count: optionalLong(wire[StatisticsField.nanCount]),
  };
  if (element.unsupportedLogicalType) {
    return result;
  }
  const bounds: [
    key: 'max' | 'min' | 'max_value' | 'min_value',
    raw: unknown,
  ][] = [
    ['max', wire[StatisticsField.max]],
    ['min', wire[StatisticsField.min]],
    ['max_value', wire[StatisticsField.maxValue]],
    ['min_value', wire[StatisticsField.minValue]],
  ];
  for (const [key, raw] of bounds) {
    if (!(raw instanceof Uint8Array)) {
      continue;
    }
    // Footer bounds use physical values. Pruning also keeps the original
    // encoded bytes.
    const value = readParquetBound(element, raw);
    if (value !== undefined) {
      result[key] = value;
    }
  }
  return result;
}

export function columnPruningStatistics(
  stats: WireStruct | undefined,
): ParquetColumnStatistics | undefined {
  if (!stats) {
    return;
  }
  const {
    [StatisticsField.max]: legacyMax,
    [StatisticsField.min]: legacyMin,
    [StatisticsField.nullCount]: nullCount,
    [StatisticsField.maxValue]: maxValue,
    [StatisticsField.minValue]: minValue,
    [StatisticsField.nanCount]: nanCount,
  } = stats;
  return {
    ...(legacyMax instanceof Uint8Array && { legacyMax }),
    ...(legacyMin instanceof Uint8Array && { legacyMin }),
    ...(typeof nullCount === 'bigint' && { nullCount }),
    ...(maxValue instanceof Uint8Array && { maxValue }),
    ...(minValue instanceof Uint8Array && { minValue }),
    ...(typeof nanCount === 'bigint' && { nanCount }),
  };
}

export function columnMetadata(
  wire: WireStruct,
  element: SchemaElement | undefined,
  statistics?: WireStruct,
): ColumnMetaData {
  const type = enumValue(
    parquetTypes,
    wire[ColumnMetaDataField.type],
    'column type',
  );
  const column: ColumnMetaData = {
    type,
    encodings: list(
      wire[ColumnMetaDataField.encodings],
      'column encodings',
    ).map((value) => enumValue(parquetEncodings, value, 'encoding')),
    path_in_schema: list(
      wire[ColumnMetaDataField.pathInSchema],
      'column path',
    ).map((value) => string(value, 'column path component')),
    codec: enumValue(
      parquetCodecs,
      wire[ColumnMetaDataField.codec],
      'compression codec',
    ),
    num_values: i64(wire[ColumnMetaDataField.numValues], 'column value count'),
    total_uncompressed_size: i64(
      wire[ColumnMetaDataField.totalUncompressedSize],
      'uncompressed column size',
    ),
    total_compressed_size: i64(
      wire[ColumnMetaDataField.totalCompressedSize],
      'compressed column size',
    ),
    data_page_offset: i64(
      wire[ColumnMetaDataField.dataPageOffset],
      'data page offset',
    ),
    index_page_offset: optionalLong(wire[ColumnMetaDataField.indexPageOffset]),
    dictionary_page_offset: optionalLong(
      wire[ColumnMetaDataField.dictionaryPageOffset],
    ),
    bloom_filter_offset: optionalLong(
      wire[ColumnMetaDataField.bloomFilterOffset],
    ),
    bloom_filter_length: optionalNumber(
      wire[ColumnMetaDataField.bloomFilterLength],
    ),
  };
  const values = keyValues(wire[ColumnMetaDataField.keyValueMetadata]);
  if (values) {
    column.key_value_metadata = values;
  }
  if (statistics) {
    column.statistics = stats(statistics, {
      ...element,
      type,
      name: element?.name ?? '',
    });
  }
  if (wire[ColumnMetaDataField.encodingStats]) {
    column.encoding_stats = wireStructures(
      wire[ColumnMetaDataField.encodingStats],
      'encoding statistics',
    ).map((entry) => ({
      page_type: enumValue(
        parquetPageTypes,
        entry[PageEncodingStatsField.pageType],
        'page type',
      ),
      encoding: enumValue(
        parquetEncodings,
        entry[PageEncodingStatsField.encoding],
        'encoding',
      ),
      count: number(entry[PageEncodingStatsField.count], 'encoding count'),
    }));
  }
  const sizes = wireStruct(wire[ColumnMetaDataField.sizeStatistics]);
  if (sizes) {
    column.size_statistics = {
      unencoded_byte_array_data_bytes: optionalLong(
        sizes[SizeStatisticsField.unencodedByteArrayDataBytes],
      ),
      repetition_level_histogram: optionalLongs(
        sizes[SizeStatisticsField.repetitionLevelHistogram],
      ),
      definition_level_histogram: optionalLongs(
        sizes[SizeStatisticsField.definitionLevelHistogram],
      ),
    };
  }
  const spatial = wireStruct(wire[ColumnMetaDataField.geospatialStatistics]);
  if (spatial) {
    const box = wireStruct(spatial[GeospatialStatisticsField.bbox]);
    const types = wireList(spatial[GeospatialStatisticsField.geospatialTypes]);
    column.geospatial_statistics = {
      geospatial_types: types?.every((item) => typeof item === 'number')
        ? types
        : undefined,
    };
    if (box) {
      column.geospatial_statistics.bbox = {
        xmin: number(box[BoundingBoxField.xmin], 'bounding box xmin'),
        xmax: number(box[BoundingBoxField.xmax], 'bounding box xmax'),
        ymin: number(box[BoundingBoxField.ymin], 'bounding box ymin'),
        ymax: number(box[BoundingBoxField.ymax], 'bounding box ymax'),
        zmin: optionalNumber(box[BoundingBoxField.zmin]),
        zmax: optionalNumber(box[BoundingBoxField.zmax]),
        mmin: optionalNumber(box[BoundingBoxField.mmin]),
        mmax: optionalNumber(box[BoundingBoxField.mmax]),
      };
    }
  }
  return column;
}
