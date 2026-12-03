import type {
  ColumnChunk,
  ColumnIndex,
  ColumnMetaData,
  CompressionCodec,
  Encoding,
  OffsetIndex,
  RowGroup,
  SchemaElement,
} from '../types.js';
import type { ParquetBound } from './column/values.js';

export type Compressors = Partial<
  Record<CompressionCodec, (input: Uint8Array) => Uint8Array>
>;

export interface ColumnEncoder {
  columnName: string;
  element: SchemaElement;
  schemaPath: SchemaElement[];
  codec: CompressionCodec;
  compressors: Compressors;
  stats: boolean;
  statisticsTruncateLength?: number;
  pageSize: number;
  maxDecodedPageBytes: number;
  maxPageValues: number;
  dictionarySize: number;
  columnIndex: boolean;
  encoding?: Encoding;
}

export interface ChunkStatistics {
  min_value?: ParquetBound;
  max_value?: ParquetBound;
  null_count: bigint;
  nan_count?: bigint;
}

export interface WrittenColumnMetadata extends ColumnMetaData {
  statistics?: ChunkStatistics;
}

export interface WrittenColumnChunk extends ColumnChunk {
  meta_data: WrittenColumnMetadata;
}

export interface WrittenRowGroup extends RowGroup {
  columns: WrittenColumnChunk[];
}

export interface PageColumnIndex extends ColumnIndex {
  nan_counts?: bigint[];
}

export interface PageIndexes {
  chunk: WrittenColumnChunk;
  columnIndex?: PageColumnIndex;
  offsetIndex?: OffsetIndex;
  bloomFilter?: Uint32Array;
}
