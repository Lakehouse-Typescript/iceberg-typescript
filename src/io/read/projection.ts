import type { Field, Primitive, Schema } from '../../metadata/types.js';
import type { NameMappingField, parquetNativeColumns }
  from '../../metadata/name-mapping.js';
import type { OrcReadOptions } from '../../orc/read/encryption.js';
import type {
  PredicateMetrics, VariantField,
} from '../../predicate/expression/types.js';
import type { fileReadTypeContext, FileReadTypeContext } from './types.js';
import type { ReadLimits } from './limits.js';
import type {
  readAheadBufferBudget, ReadAheadBufferBudget,
  readAheadDemand, ReadAheadDemand,
} from './ahead-budget.js';
import type { Row } from '../../rows/index.js';
import { bytesPerKibibyte } from '../../units/bytes.js';

export const smallParquetRangeBytes = 16 * bytesPerKibibyte;
export const localParquetReadAheadBytes = 256 * bytesPerKibibyte;

export type StoredFieldType = (
  path: readonly number[],
) => Primitive | undefined;
export type StoredFieldPath = (id: number) => Field[] | undefined;

export interface ReadPruning {
  fieldIds: ReadonlySet<number>;
  bloomFieldIds?: ReadonlySet<number>;
  variantFields?: readonly VariantField[];
  mightMatch(metrics: PredicateMetrics): boolean;
  onSkip(rows: bigint): void;
}

export const onFileRowCount = Symbol('physical file row count');
export const avroImportSchema = Symbol('Avro import schema');
export const validateImportDefaults = Symbol('validate import defaults');

interface SchemaResolution {
  [onFileRowCount]?: (count: bigint) => void;
  [validateImportDefaults]?: (
    schema: Schema, hasField: (path: readonly number[]) => boolean,
  ) => void;
  nameMapping?: NameMappingField[];
  identity?: ReadonlyMap<number, unknown>;
  /** Validate these fields even when the row projection reads fewer fields. */
  validationSchema?: Schema;
  validateStoredFieldIds?: (ids: ReadonlySet<number>) => void;
  validateStoredSchema?: (
    hasField: (path: readonly number[]) => boolean,
    childIds: (path: readonly number[]) => readonly number[],
    isRequired: (path: readonly number[]) => boolean,
  ) => void;
  // Returning null stops after reading the stored schema.
  resolveSchema?: (
    fieldType: StoredFieldType,
    fieldPath: StoredFieldPath,
  ) => Schema | null;
}

interface FileLayoutOptions {
  tableLocation?: string;
  retainFileUris?: true;
  includeColumnSizes?: boolean;
  onFileLayout?: (layout: ReadFileLayout) => void;
}

interface SchemaProjection<Limits> extends SchemaResolution, FileLayoutOptions {
  [fileReadTypeContext]?: FileReadTypeContext;
  readLimits?: Limits;
}

export interface AvroReadProjection<Limits = ReadLimits>
  extends SchemaProjection<Limits> {
  [avroImportSchema]?: Schema;
}

export interface OrcReadProjection<Limits = ReadLimits>
  extends SchemaProjection<Limits> {
  orc?: OrcReadOptions;
  /** Borrow ORC primitive and struct buffers for an unfiltered Arrow scan. */
  orcNativeColumns?: true;
  orcUnmaskedFieldIds?: ReadonlySet<number>;
  orcPruning?: ReadPruning;
}

interface ParquetPruningOptions {
  parquetPruning?: ReadPruning & {
    allMatch?(metrics: PredicateMetrics): boolean;
  };
  parquetFilter?: {
    field: Field;
    matches(row: Row): boolean;
  };
  /** An Arrow range filter evaluates every row the reader returns. */
  parquetFilterDecodedIntegers?: true;
  parquetRange?: { start: bigint; end: bigint; onSkip(rows: bigint): void };
}

interface ParquetReadScheduling {
  [readAheadBufferBudget]?: ReadAheadBufferBudget;
  [readAheadDemand]?: ReadAheadDemand;
  parquetFilePrefix?: number | undefined;
  parquetFooterWindow?: number;
  parquetMergeLeadingRange?: true;
  parquetReadWhole?: boolean;
  parquetRowGroupConcurrency?: number;
  parquetSerialDecode?: true;
  parquetReadSignal?: AbortSignal;
  requestParquetWorker?: () => void;
  cancelParquetReads?: () => void;
}

interface ParquetReadOutput {
  [parquetNativeColumns]?: 'utf8' | 'nested';
  parquetDecimalFields?: ReadonlySet<number>;
  parquetVariantProjection?: ReadonlyMap<number, readonly VariantField[]>;
}

export interface ParquetReadProjection<Limits = ReadLimits>
  extends SchemaProjection<Limits>,
  ParquetPruningOptions, ParquetReadScheduling, ParquetReadOutput {}

export interface ReadProjection
  extends AvroReadProjection, OrcReadProjection, ParquetReadProjection {}

export interface ReadFileLayout {
  fieldIds: ReadonlySet<number>;
  splitOffsets?: bigint[];
  columnSizes?: ReadonlyMap<number, bigint>;
}
