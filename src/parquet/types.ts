import type { PackedUtf8 } from '../rows/packed-utf8.js';
import type { NullableInt32Slice, PackedUtf8List } from '../rows/batches.js';
import type { UniformBinaryPage } from './read/pages/binary.js';

import type {
  parquetCodecs,
  parquetConvertedTypes,
  parquetEdges,
  parquetEncodings,
  parquetOrders,
  ParquetPageType,
  DecodedPrimitive,
  parquetRepetitions,
  parquetTypes,
} from './format.js';

export type ParquetType = (typeof parquetTypes)[number];
export type Encoding = (typeof parquetEncodings)[number];
export type CompressionCodec = (typeof parquetCodecs)[number];
export type TimeUnit = 'MILLIS' | 'MICROS' | 'NANOS';

type LogicalType =
  | {
      type:
        | 'STRING'
        | 'MAP'
        | 'LIST'
        | 'ENUM'
        | 'DATE'
        | 'NULL'
        | 'JSON'
        | 'BSON'
        | 'UUID'
        | 'FLOAT16'
        | 'FILE';
    }
  | { type: 'DECIMAL'; scale: number; precision: number }
  | { type: 'TIME' | 'TIMESTAMP'; isAdjustedToUTC: boolean; unit: TimeUnit }
  | { type: 'INTEGER'; isSigned: boolean; bitWidth: number }
  | { type: 'FINITE_VECTOR'; numElements: number }
  | { type: 'VARIANT'; specification_version?: number | undefined }
  | { type: 'GEOMETRY'; crs?: string }
  | {
      type: 'GEOGRAPHY';
      crs?: string;
      algorithm?: (typeof parquetEdges)[number];
    };

export interface SchemaElement {
  name: string;
  type?: ParquetType;
  type_length?: number | undefined;
  repetition_type?: (typeof parquetRepetitions)[number];
  num_children?: number | undefined;
  converted_type?: (typeof parquetConvertedTypes)[number];
  scale?: number | undefined;
  precision?: number | undefined;
  field_id?: number | undefined;
  logical_type?: LogicalType;
  unsupportedLogicalType?: true;
  /**
   * Internal flattened leaf of an optional struct with its own optional value.
   */
  structLeafDefinition?: 2;
}

export interface SchemaTree {
  element: SchemaElement;
  path: string[];
  children: SchemaTree[];
  count: number;
}

export interface KeyValue {
  key: string;
  value?: string;
}

export interface FileMetaData {
  version: number;
  schema: SchemaElement[];
  num_rows: bigint;
  row_groups: RowGroup[];
  key_value_metadata?: KeyValue[];
  created_by?: string;
  metadata_length: number;
}

export interface RowGroup {
  columns: ColumnChunk[];
  num_rows: bigint;
  total_byte_size: bigint;
  sorting_columns?: {
    column_idx: number;
    descending: boolean;
    nulls_first: boolean;
  }[];
  file_offset?: bigint | undefined;
  total_compressed_size?: bigint | undefined;
  ordinal?: number | undefined;
}

export interface ColumnChunk {
  file_offset: bigint;
  file_path?: string;
  meta_data?: ColumnMetaData;
  offset_index_offset?: bigint | undefined;
  offset_index_length?: number | undefined;
  column_index_offset?: bigint | undefined;
  column_index_length?: number | undefined;
  crypto_metadata?: Record<string, unknown> | undefined;
  encrypted_column_metadata?: Uint8Array | undefined;
}

interface ColumnPhysicalLayout {
  type: ParquetType;
  encodings: Encoding[];
  path_in_schema: string[];
  codec: CompressionCodec;
  num_values: bigint;
  total_uncompressed_size: bigint;
  total_compressed_size: bigint;
  data_page_offset: bigint;
  index_page_offset?: bigint | undefined;
  dictionary_page_offset?: bigint | undefined;
}

interface ColumnIndexes {
  bloom_filter_offset?: bigint | undefined;
  bloom_filter_length?: number | undefined;
}

interface ColumnStatistics {
  key_value_metadata?: KeyValue[];
  statistics?: Statistics;
  encoding_stats?: {
    page_type: ParquetPageType;
    encoding: Encoding;
    count: number;
  }[];
  size_statistics?: {
    unencoded_byte_array_data_bytes?: bigint | undefined;
    repetition_level_histogram?: bigint[] | undefined;
    definition_level_histogram?: bigint[] | undefined;
  };
  geospatial_statistics?: GeospatialStatistics;
}

export interface ColumnMetaData
  extends ColumnPhysicalLayout, ColumnIndexes, ColumnStatistics {}

type Bound = bigint | boolean | number | string | Uint8Array;
export interface Statistics {
  max?: Bound;
  min?: Bound;
  max_value?: Bound;
  min_value?: Bound;
  null_count?: bigint | undefined;
  distinct_count?: bigint | undefined;
  is_max_value_exact?: boolean | undefined;
  is_min_value_exact?: boolean | undefined;
}

export interface BoundingBox {
  xmin: number;
  xmax: number;
  ymin: number;
  ymax: number;
  zmin?: number | undefined;
  zmax?: number | undefined;
  mmin?: number | undefined;
  mmax?: number | undefined;
}

export interface GeospatialStatistics {
  bbox?: BoundingBox;
  geospatial_types?: number[] | undefined;
}

export interface PageLocation {
  offset: bigint;
  compressed_page_size: number;
  first_row_index: bigint;
}

export interface OffsetIndex {
  page_locations: PageLocation[];
  unencoded_byte_array_data_bytes?: bigint[];
}

export interface ColumnIndex {
  null_pages: boolean[];
  min_values: Uint8Array[];
  max_values: Uint8Array[];
  boundary_order: (typeof parquetOrders)[number];
  null_counts?: bigint[];
  repetition_level_histograms?: bigint[];
  definition_level_histograms?: bigint[];
}

export type DecodedArray =
  | unknown[]
  | Uint8Array
  | Uint32Array
  | Int32Array
  | BigInt64Array
  | BigUint64Array
  | Float32Array
  | Float64Array;

export type Compressors = Partial<
  Record<
    CompressionCodec,
    (input: Uint8Array, outputLength: number) => Uint8Array
  >
>;

export interface AsyncBuffer {
  byteLength: number;
  /** Small integer runs can be decoded on the scanning thread. */
  readonly inlineSmallIntegerRuns?: true;
  view?(start: number, end: number): Uint8Array;
  /** Reads a range whose backing storage can be retained by the decoder. */
  readOwned?(start: number, end: number): Promise<Uint8Array>;
  slice(start: number, end?: number): ArrayBuffer | Promise<ArrayBuffer>;
}

export interface ColumnData {
  columnName: string;
  columnData: DecodedArray;
  rowStart: number;
  rowEnd: number;
  /** The decoder validated every value as a non-null UTF-8 string. */
  decodedStrings?: true;
  /** The decoder produced canonical values or nulls for this type. */
  decodedPrimitive?: DecodedPrimitive;
  hasNulls?: true;
  utf8?: true;
  packedUtf8?: PackedUtf8;
  packedInt32?: NullableInt32Slice;
  packedUtf8List?: PackedUtf8List;
  decodedIntList?: {
    elementId: number;
    elementRequired: boolean;
    required: boolean;
    read(row: number): unknown[] | null;
  };
  uniformBinary?: UniformBinaryPage;
  structParentValidity?: Uint8Array;
}
